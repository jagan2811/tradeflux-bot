"""
Dashboard login endpoints (core/auth.py has the rules, apps/api/auth_gate.py
the gate):

  GET  /login             the login page
  POST /api/auth/login    {username, password} -> session cookie (7 days)
  POST /api/auth/logout   ends the session and clears the cookie
  GET  /api/auth/status   whether login is on, set up, and who is logged in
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
from core.config.settings import settings
from core.logging import setup_logger

logger = setup_logger("DashboardAuth")
router = APIRouter()
throttle = auth.LoginThrottle()

_LOGIN_PAGE = Path(__file__).resolve().parents[1] / "frontend" / "login.html"
# Every wrong password waits this long, so a guesser can't go faster than it.
_FAILURE_DELAY_SECONDS = 0.6


class LoginPayload(BaseModel):
    username: str = Field(max_length=100)
    password: str = Field(max_length=200)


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

    if not auth.check_credentials(settings, payload.username.strip(), payload.password):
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


@router.post("/api/auth/logout")
async def logout(request: Request, session: AsyncSession = Depends(get_db_session)):
    await auth.end_session(session, session_cookie(request.scope))
    response = JSONResponse({"ok": True})
    response.delete_cookie(auth.COOKIE_NAME, path="/", httponly=True, samesite="strict")
    return response
