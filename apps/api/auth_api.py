"""
Dashboard login endpoints (core/auth.py has the rules, apps/api/auth_gate.py
the gate):

  GET  /login             the login page
  POST /api/auth/login    {username, password} -> session cookie (7 days)
  POST /api/auth/logout   ends the session and clears the cookie
  GET  /api/auth/status   whether login is on, set up, and who is logged in
  POST /api/auth/forgot   {username} -> sends a reset code to the alert channel
  POST /api/auth/reset    {username, code, new_password} -> changes the password
"""
import asyncio
from pathlib import Path

from fastapi import APIRouter, Depends, Request
from fastapi.responses import FileResponse, JSONResponse, RedirectResponse
from pydantic import BaseModel, Field
from sqlalchemy.ext.asyncio import AsyncSession

from apps.api.auth_gate import session_cookie
from apps.api.dependencies import get_db_session
from core import auth
from core.alerting import send_alert
from core.config.settings import settings
from core.logging import setup_logger
from core.password_hash import MIN_PASSWORD_LENGTH

logger = setup_logger("DashboardAuth")
router = APIRouter()
throttle = auth.LoginThrottle()
# Separate from the login's counts, so being locked out there doesn't also
# block the reset.
reset_throttle = auth.LoginThrottle()
reset_codes = auth.ResetCodes()
_background = set()          # keeps running alert tasks from being garbage-collected

_LOGIN_PAGE = Path(__file__).resolve().parents[1] / "frontend" / "login.html"
# Every wrong password waits this long, so a guesser can't go faster than it.
_FAILURE_DELAY_SECONDS = 0.6


class LoginPayload(BaseModel):
    username: str = Field(max_length=100)
    password: str = Field(max_length=200)


class ForgotPayload(BaseModel):
    username: str = Field(max_length=100)


class ResetPayload(BaseModel):
    username: str = Field(max_length=100)
    code: str = Field(max_length=40)
    new_password: str = Field(max_length=200)


def client_address(request: Request) -> str:
    """The visitor's address: Cloudflare's header behind its tunnel, else the
    first X-Forwarded-For hop (Tailscale serve), else the socket's peer."""
    cf = request.headers.get("cf-connecting-ip")
    if cf:
        return cf.strip()
    forwarded = request.headers.get("x-forwarded-for")
    if forwarded:
        return forwarded.split(",")[0].strip()
    return request.client.host if request.client else "unknown"


def _is_https(request: Request) -> bool:
    return request.url.scheme == "https" or request.headers.get("x-forwarded-proto", "").lower() == "https"


def _can_reset() -> bool:
    return bool(settings.DASHBOARD_AUTH_ENABLED and auth.is_configured(settings) and settings.ALERT_WEBHOOK_URL.strip())


def _alert_in_background(title: str, message: str, level: str) -> None:
    task = asyncio.create_task(send_alert(title, message, level))
    _background.add(task)
    task.add_done_callback(_background.discard)


_RESET_UNAVAILABLE = ("The password can't be reset from here: no alert channel is set up to send a code to. "
                      "On the server, run `python3 scripts/set_dashboard_password.py`, then `docker compose up -d`.")


def _too_many(wait: int) -> JSONResponse:
    minutes = max(1, round(wait / 60))
    return JSONResponse(status_code=429, content={
        "detail": f"Too many attempts. Try again in about {minutes} minute{'s' if minutes != 1 else ''}."})


@router.get("/login", include_in_schema=False)
async def login_page(request: Request, session: AsyncSession = Depends(get_db_session)):
    if settings.DASHBOARD_AUTH_ENABLED and await auth.session_user(session, session_cookie(request.scope)):
        return RedirectResponse("/", status_code=302)
    return FileResponse(_LOGIN_PAGE, media_type="text/html", headers={"Cache-Control": "no-store"})


@router.get("/api/auth/status")
async def auth_status(request: Request, session: AsyncSession = Depends(get_db_session)):
    user = await auth.session_user(session, session_cookie(request.scope)) if settings.DASHBOARD_AUTH_ENABLED else None
    return {
        "auth_enabled": settings.DASHBOARD_AUTH_ENABLED,
        "configured": auth.is_configured(settings),
        "user": user,
        "session_days": auth.SESSION_DAYS,
        "can_reset": _can_reset(),
    }


@router.post("/api/auth/login")
async def login(payload: LoginPayload, request: Request, session: AsyncSession = Depends(get_db_session)):
    if not settings.DASHBOARD_AUTH_ENABLED:
        return {"ok": True, "username": None}
    if not auth.is_configured(settings):
        return JSONResponse(status_code=503, content={"detail": (
            "No dashboard login is set up yet. On the server, run "
            "`python3 scripts/set_dashboard_password.py`, then `docker compose up -d`.")})

    address = client_address(request)
    keys = (f"ip:{address}", f"user:{payload.username.strip().lower()}")
    wait = throttle.locked_for(*keys)
    if wait:
        minutes = max(1, round(wait / 60))
        return JSONResponse(status_code=429, content={
            "detail": f"Too many wrong passwords. Try again in about {minutes} minute{'s' if minutes != 1 else ''}."})

    stored = await auth.current_password_hash(session, settings)
    if not auth.check_credentials(settings, payload.username.strip(), payload.password, stored):
        throttle.failed(*keys)
        logger.warning(f"Dashboard login failed for '{payload.username.strip()[:40]}' from {address}")
        await asyncio.sleep(_FAILURE_DELAY_SECONDS)
        return JSONResponse(status_code=401, content={"detail": "Wrong username or password."})

    throttle.succeeded(*keys)
    token, expires = await auth.create_session(session, settings.DASHBOARD_USERNAME, request.headers.get("user-agent", ""))
    logger.info(f"Dashboard login: '{settings.DASHBOARD_USERNAME}' from {address}")
    response = JSONResponse({"ok": True, "username": settings.DASHBOARD_USERNAME,
                             "expires_at": expires.isoformat() + "Z"})
    response.set_cookie(
        auth.COOKIE_NAME, token, max_age=int(auth.SESSION_LIFETIME.total_seconds()), path="/",
        httponly=True, samesite="strict", secure=_is_https(request),
    )
    return response


@router.post("/api/auth/forgot")
async def forgot_password(payload: ForgotPayload, request: Request):
    """Sends a one-time code to the alert channel. The answer is the same for a
    wrong username, and doesn't wait for the send, so neither gives it away."""
    if not _can_reset():
        return JSONResponse(status_code=503, content={"detail": _RESET_UNAVAILABLE})
    address = client_address(request)
    key = f"forgot:{address}"
    wait = reset_throttle.locked_for(key)
    if wait:
        return _too_many(wait)
    reset_throttle.failed(key)                       # counts every request, not only wrong ones
    if auth.username_matches(settings, payload.username.strip()):
        code = reset_codes.issue()
        if code:
            logger.warning(f"Dashboard password reset code requested from {address}")
            _alert_in_background(
                "TradeFlux password reset",
                f"Reset code: {code}\nIt works once, for {auth.RESET_CODE_MINUTES} minutes.\n"
                "If you didn't ask for this, ignore it and don't share the code: your password hasn't changed.",
                "info")
    return {"ok": True, "minutes": auth.RESET_CODE_MINUTES, "min_password_length": MIN_PASSWORD_LENGTH}


@router.post("/api/auth/reset")
async def reset_password(payload: ResetPayload, request: Request, session: AsyncSession = Depends(get_db_session)):
    if not _can_reset():
        return JSONResponse(status_code=503, content={"detail": _RESET_UNAVAILABLE})
    address = client_address(request)
    key = f"reset:{address}"
    wait = reset_throttle.locked_for(key)
    if wait:
        return _too_many(wait)
    # Before the code is used up.
    if len(payload.new_password) < MIN_PASSWORD_LENGTH:
        return JSONResponse(status_code=400, content={
            "detail": f"Use at least {MIN_PASSWORD_LENGTH} characters for the new password."})
    if not (auth.username_matches(settings, payload.username.strip()) and reset_codes.redeem(payload.code)):
        reset_throttle.failed(key)
        logger.warning(f"Dashboard password reset refused from {address}")
        await asyncio.sleep(_FAILURE_DELAY_SECONDS)
        return JSONResponse(status_code=400, content={
            "detail": "That code is wrong or has expired. Check it, or ask for a new one."})
    await auth.set_password(session, settings, payload.new_password)
    reset_throttle.succeeded(key)
    throttle.succeeded(f"ip:{address}", f"user:{settings.DASHBOARD_USERNAME.lower()}")
    logger.warning(f"Dashboard password changed with a reset code from {address}")
    _alert_in_background(
        "TradeFlux password changed",
        "The dashboard password was reset and every device was signed out. If this wasn't you, set a new "
        "password on the server now: python3 scripts/set_dashboard_password.py, then docker compose up -d.",
        "critical")
    return {"ok": True}


@router.post("/api/auth/logout")
async def logout(request: Request, session: AsyncSession = Depends(get_db_session)):
    await auth.end_session(session, session_cookie(request.scope))
    response = JSONResponse({"ok": True})
    response.delete_cookie(auth.COOKIE_NAME, path="/", httponly=True, samesite="strict")
    return response
