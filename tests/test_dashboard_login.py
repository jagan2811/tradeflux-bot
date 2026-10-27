"""
Dashboard login (core/auth.py, apps/api/auth_gate.py, apps/api/auth_api.py):
nothing is served without a session -- pages redirect to /login, API calls get
401, WebSockets are refused -- except /login and /api/auth/*, requests with
the API key, and the engine's /api/internal/* pushes with their token.
"""
import time
from datetime import timedelta

import httpx
import pytest
from sqlalchemy import text

import apps.api.auth_api as auth_api
from apps.api.api_server import app
from core import auth
from core.config.settings import settings
from core.password_hash import hash_password, verify_password
from core.time_utils import utcnow

USER, PASSWORD, API_KEY = "trader", "correct horse battery", "test-api-key"


@pytest.fixture
async def login_on(db_session, monkeypatch):
    monkeypatch.setattr(settings, "DASHBOARD_AUTH_ENABLED", True)
    monkeypatch.setattr(settings, "DASHBOARD_USERNAME", USER)
    monkeypatch.setattr(settings, "DASHBOARD_PASSWORD_HASH", hash_password(PASSWORD))
    monkeypatch.setattr(settings, "INTERNAL_API_KEY", API_KEY)
    monkeypatch.setattr(auth_api, "_FAILURE_DELAY_SECONDS", 0)
    monkeypatch.setattr(auth_api, "throttle", auth.LoginThrottle())
    auth.forget_cached_sessions()
    await db_session.execute(text("DELETE FROM dashboard_sessions"))
    await db_session.commit()
    yield db_session
    auth.forget_cached_sessions()
    await db_session.execute(text("DELETE FROM dashboard_sessions"))
    await db_session.commit()


def _client(**kw):
    transport = httpx.ASGITransport(app=app, client=("127.0.0.1", 50000))
    return httpx.AsyncClient(transport=transport, base_url="http://test", **kw)


async def _login(c, username=USER, password=PASSWORD):
    return await c.post("/api/auth/login", json={"username": username, "password": password})


# --- Passwords ------------------------------------------------------------------

def test_passwords_are_stored_only_as_a_salted_hash():
    a, b = hash_password(PASSWORD), hash_password(PASSWORD)
    assert a != b and PASSWORD not in a and "$" not in a        # salted; nothing compose would expand
    assert verify_password(PASSWORD, a) and not verify_password("wrong password", a)
    assert not verify_password(PASSWORD, "garbage") and not verify_password(PASSWORD, "")


def test_the_setup_script_writes_only_the_hash(tmp_path, monkeypatch):
    from scripts import set_dashboard_password as script
    env = tmp_path / ".env"
    env.write_text("INTERNAL_API_KEY=abc\nDASHBOARD_USERNAME=old\n", encoding="utf-8")
    monkeypatch.setattr("builtins.input", lambda _prompt: "trader")
    answers = iter([PASSWORD, PASSWORD])
    monkeypatch.setattr(script.getpass, "getpass", lambda _prompt: next(answers))
    assert script.main(["--env", str(env)]) == 0
    values = dict(line.split("=", 1) for line in env.read_text(encoding="utf-8").splitlines())
    assert values["DASHBOARD_USERNAME"] == "trader" and values["INTERNAL_API_KEY"] == "abc"
    assert verify_password(PASSWORD, values["DASHBOARD_PASSWORD_HASH"]) and PASSWORD not in env.read_text()


def test_the_setup_script_refuses_a_short_or_mismatched_password(tmp_path, monkeypatch):
    from scripts import set_dashboard_password as script
    env = tmp_path / ".env"
    env.write_text("X=1\n", encoding="utf-8")
    monkeypatch.setattr("builtins.input", lambda _prompt: "trader")
    answers = iter(["short", "short"])
    monkeypatch.setattr(script.getpass, "getpass", lambda _prompt: next(answers))
    assert script.main(["--env", str(env)]) == 1
    answers = iter([PASSWORD, PASSWORD + "x"])
    assert script.main(["--env", str(env)]) == 1
    assert env.read_text() == "X=1\n"


def test_lockout_after_five_wrong_passwords_then_it_expires():
    t = auth.LoginThrottle(max_failures=5, window_seconds=0.2)
    for _ in range(4):
        t.failed("ip:1.2.3.4")
    assert t.locked_for("ip:1.2.3.4") == 0
    t.failed("ip:1.2.3.4")
    assert t.locked_for("ip:1.2.3.4") > 0
    time.sleep(0.25)
    assert t.locked_for("ip:1.2.3.4") == 0


# --- The gate --------------------------------------------------------------------

async def test_nothing_is_served_without_a_login(login_on):
    async with _client() as c:
        for path in ("/api/positions", "/api/health", "/api/bots", "/api/notes", "/api/backtest/runs"):
            r = await c.get(path)
            assert r.status_code == 401 and r.json()["detail"] == "Login required", path
        page = await c.get("/")
        assert page.status_code == 302 and page.headers["location"] == "/login"
        deep = await c.get("/assets/coins/manifest.js")
        assert deep.status_code == 302 and deep.headers["location"].startswith("/login?next=")
        assert (await c.get("/login")).status_code == 200
        status = (await c.get("/api/auth/status")).json()
        assert status == {"auth_enabled": True, "configured": True, "user": None, "session_days": 7}


async def test_logging_in_sets_a_7_day_httponly_strict_cookie_and_opens_everything(login_on):
    async with _client() as c:
        r = await _login(c)
        assert r.status_code == 200 and r.json()["username"] == USER
        cookie = r.headers["set-cookie"].lower()
        assert "httponly" in cookie and "samesite=strict" in cookie and f"max-age={7 * 86400}" in cookie
        assert "secure" not in cookie                                  # plain http here
        assert (await c.get("/api/health")).status_code == 200
        assert (await c.get("/")).status_code == 200
        assert (await c.get("/api/auth/status")).json()["user"] == USER
        assert (await c.get("/login")).status_code == 302              # already signed in
    # Only the token's hash is stored.
    stored = (await login_on.execute(text("SELECT token_hash FROM dashboard_sessions"))).scalars().all()
    assert len(stored) == 1 and len(stored[0]) == 64


async def test_the_cookie_is_secure_behind_https(login_on):
    async with _client(headers={"X-Forwarded-Proto": "https"}) as c:
        assert "secure" in (await _login(c)).headers["set-cookie"].lower()


async def test_wrong_credentials_are_refused_and_lock_out(login_on):
    async with _client() as c:
        assert (await _login(c, password="nope")).status_code == 401
        assert (await _login(c, username="someone")).status_code == 401
        for _ in range(3):
            await _login(c, password="nope")
        locked = await _login(c)                                       # even the right password
        assert locked.status_code == 429 and "Too many wrong passwords" in locked.json()["detail"]
        assert (await c.get("/api/health")).status_code == 401


async def test_without_an_account_set_up_the_dashboard_stays_locked(login_on, monkeypatch):
    monkeypatch.setattr(settings, "DASHBOARD_PASSWORD_HASH", "")
    async with _client() as c:
        r = await _login(c)
        assert r.status_code == 503 and "set_dashboard_password" in r.json()["detail"]
        assert (await c.get("/api/health")).status_code == 401


async def test_logout_and_expiry_end_the_session(login_on):
    async with _client() as c:
        await _login(c)
        await c.post("/api/auth/logout")
        assert (await c.get("/api/health")).status_code == 401
    async with _client() as c:
        await _login(c)
        await login_on.execute(text("UPDATE dashboard_sessions SET expires_at = :t"), {"t": utcnow() - timedelta(seconds=1)})
        await login_on.commit()
        auth.forget_cached_sessions()
        assert (await c.get("/api/health")).status_code == 401


async def test_control_actions_need_the_session_and_the_dashboard_header(login_on):
    async with _client() as c:
        await _login(c)
        bare = await c.post("/api/settings/reserved-margin", json={})
        assert bare.status_code == 401                                  # a cross-site form can't add the header
        ok = await c.post("/api/settings/reserved-margin", json={}, headers={"X-Requested-With": "nexus-dashboard"})
        assert ok.status_code == 200


async def test_the_api_key_still_works_for_scripts(login_on):
    async with _client(headers={"X-API-Key": API_KEY}) as c:
        assert (await c.get("/api/health")).status_code == 200
        assert (await c.post("/api/settings/reserved-margin", json={})).status_code == 200
    async with _client(headers={"X-API-Key": "wrong"}) as c:
        assert (await c.get("/api/health")).status_code == 401


async def test_internal_pushes_need_their_token_not_a_private_address(login_on):
    tick = {"symbol": "BTCUSDT", "price": 1.0, "change_pct": 0.0}
    async with _client() as c:                                         # 127.0.0.1, as behind a tunnel
        assert (await c.post("/api/internal/tick", json=tick)).status_code == 403
        r = await c.post("/api/internal/tick", json=tick, headers={"X-Internal-Token": API_KEY})
        assert r.status_code == 200


async def test_live_channels_refuse_a_visitor_without_a_session(login_on):
    """The WebSocket handshake goes through the same gate: refused (close
    4401, which the server answers with HTTP 403) without a session."""
    from apps.api.auth_gate import AuthGate
    reached, sent = [], []

    async def inner(scope, receive, send):
        reached.append(scope["path"])

    async def receive():
        return {"type": "websocket.connect"}

    async def send(message):
        sent.append(message)

    gate = AuthGate(inner)
    await gate({"type": "websocket", "path": "/ws/logs", "headers": []}, receive, send)
    assert sent == [{"type": "websocket.close", "code": 4401}] and reached == []

    async with _client() as c:
        token = (await _login(c)).cookies[auth.COOKIE_NAME]
    scope = {"type": "websocket", "path": "/ws/logs", "headers": [(b"cookie", f"{auth.COOKIE_NAME}={token}".encode())]}
    await gate(scope, receive, send)
    assert reached == ["/ws/logs"] and scope["state"]["dashboard_user"] == USER
