"""
The dashboard's login gate: an ASGI middleware in front of every page, API
call and WebSocket.

- No live session: a page redirects to /login, an API call gets 401
  {"detail": "Login required"} (the dashboard sends the browser to the login
  page on it), a WebSocket is closed with code 4401.
- /login and /api/auth/* are open (that's how you log in).
- A request with the correct X-API-Key passes too (scripts, maintenance).
- /api/internal/* (the engine and monitor pushing ticks, signals and log lines)
  needs the X-Internal-Token header instead of a session. They used to rely on
  "comes from a private address" alone -- behind a Cloudflare tunnel every
  visitor arrives from the tunnel's private address, so that check alone
  would let anyone post fake signals.

The logged-in username is put on request.state.dashboard_user, which
verify_api_key accepts in place of the API key (apps/api/dependencies.py).
Off when DASHBOARD_AUTH_ENABLED is false (the test suite).
"""
import hmac
import json
from http.cookies import SimpleCookie
from urllib.parse import quote

from core import auth
from core.config.settings import settings
from core.logging import setup_logger
from database.connection import AsyncSessionLocal

logger = setup_logger("AuthGate")

PUBLIC_PATHS = {"/login", "/api/auth/login", "/api/auth/logout", "/api/auth/status", "/api/auth/forgot",
                "/api/auth/reset", "/favicon.ico"}
INTERNAL_PREFIX = "/api/internal/"
INTERNAL_TOKEN_HEADER = b"x-internal-token"
LOGIN_REQUIRED = "Login required"


def _header(scope, name: bytes) -> str:
    for key, value in scope.get("headers") or []:
        if key == name:
            return value.decode("latin-1")
    return ""


def session_cookie(scope) -> str:
    raw = _header(scope, b"cookie")
    if not raw:
        return ""
    cookie = SimpleCookie()
    try:
        cookie.load(raw)
    except Exception:
        return ""
    morsel = cookie.get(auth.COOKIE_NAME)
    return morsel.value if morsel else ""


async def _json(send, status: int, detail: str):
    body = json.dumps({"detail": detail}).encode()
    await send({"type": "http.response.start", "status": status,
                "headers": [(b"content-type", b"application/json"), (b"content-length", str(len(body)).encode()),
                            (b"cache-control", b"no-store")]})
    await send({"type": "http.response.body", "body": body})


async def _refuse_websocket(receive, send, code: int):
    """Rejects the handshake (the server answers it with HTTP 403)."""
    message = await receive()
    if message.get("type") == "websocket.connect":
        await send({"type": "websocket.close", "code": code})


async def _redirect(send, location: str):
    await send({"type": "http.response.start", "status": 302,
                "headers": [(b"location", location.encode("latin-1")), (b"content-length", b"0"),
                            (b"cache-control", b"no-store")]})
    await send({"type": "http.response.body", "body": b""})


class AuthGate:
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] not in ("http", "websocket") or not settings.DASHBOARD_AUTH_ENABLED:
            return await self.app(scope, receive, send)
        path = scope.get("path", "")
        is_ws = scope["type"] == "websocket"

        if path in PUBLIC_PATHS:
            return await self.app(scope, receive, send)

        if path.startswith(INTERNAL_PREFIX):
            token = _header(scope, INTERNAL_TOKEN_HEADER)
            if settings.INTERNAL_API_KEY and token and hmac.compare_digest(token, settings.INTERNAL_API_KEY):
                return await self.app(scope, receive, send)
            return await _json(send, 403, "Internal endpoint")

        # Scripts and maintenance calls: the API key passes the gate (control
        # actions then check it again in verify_api_key).
        api_key = _header(scope, b"x-api-key")
        if settings.INTERNAL_API_KEY and api_key and hmac.compare_digest(api_key, settings.INTERNAL_API_KEY):
            return await self.app(scope, receive, send)

        try:
            async with AsyncSessionLocal() as session:
                user = await auth.session_user(session, session_cookie(scope))
        except Exception as e:
            logger.error(f"Session check failed (database unreachable?): {e}")
            if is_ws:
                return await _refuse_websocket(receive, send, 1013)
            return await _json(send, 503, "The bot's database didn't respond, so your login can't be checked. Try again shortly.")

        if user:
            scope.setdefault("state", {})["dashboard_user"] = user
            return await self.app(scope, receive, send)

        if is_ws:
            return await _refuse_websocket(receive, send, 4401)
        if path.startswith("/api/") or path.startswith("/ws"):
            return await _json(send, 401, LOGIN_REQUIRED)
        query = scope.get("query_string", b"").decode("latin-1")
        target = path + (f"?{query}" if query else "")
        return await _redirect(send, "/login" + (f"?next={quote(target, safe='')}" if target not in ("", "/") else ""))
