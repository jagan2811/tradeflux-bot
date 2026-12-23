"""
Dashboard login (core/auth.py, apps/api/auth_gate.py, apps/api/auth_api.py):
nothing is served without a session -- pages redirect to /login, API calls get
401, WebSockets are refused -- except /login and /api/auth/*, requests with
the API key, and the engine's /api/internal/* pushes with their token.
"""
import asyncio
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
        assert status == {"auth_enabled": True, "configured": True, "user": None, "session_days": 7,
                          "can_reset": False}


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


# --- Forgot password ----------------------------------------------------------------

NEW_PASSWORD = "a brand new password"


@pytest.fixture
async def reset_on(login_on, monkeypatch):
    """Login on, with an alert channel; yields (db session, alerts sent)."""
    sent = []

    async def fake_alert(title, message, level="critical"):
        sent.append((title, message))

    monkeypatch.setattr(settings, "ALERT_WEBHOOK_URL", "https://hooks.example.test/x")
    monkeypatch.setattr(auth_api, "send_alert", fake_alert)
    monkeypatch.setattr(auth_api, "reset_throttle", auth.LoginThrottle())
    monkeypatch.setattr(auth_api, "reset_codes", auth.ResetCodes())
    await login_on.execute(text("DELETE FROM dashboard_password"))
    await login_on.commit()
    yield login_on, sent
    await login_on.execute(text("DELETE FROM dashboard_password"))
    await login_on.commit()


async def _request_code(c, sent, username=USER):
    r = await c.post("/api/auth/forgot", json={"username": username})
    assert r.status_code == 200, r.text
    await asyncio.sleep(0)                                              # lets the background alert run
    return sent[-1][1].split("Reset code: ")[1].split("\n")[0] if sent else None


async def _reset(c, code, password=NEW_PASSWORD, username=USER):
    return await c.post("/api/auth/reset", json={"username": username, "code": code, "new_password": password})


async def test_a_reset_code_changes_the_password_and_signs_out_every_device(reset_on):
    db, sent = reset_on
    async with _client() as other, _client() as c:
        await _login(other)
        assert (await other.get("/api/health")).status_code == 200
        code = await _request_code(c, sent)
        assert (await _reset(c, code.lower().replace("-", " "))).status_code == 200   # typed loosely
        assert (await other.get("/api/health")).status_code == 401
        assert (await _login(c)).status_code == 401                     # the old password
        assert (await _login(c, password=NEW_PASSWORD)).status_code == 200
        assert (await _reset(c, code)).status_code == 400               # works once
    stored = (await db.execute(text("SELECT password_hash FROM dashboard_password"))).scalar()
    assert verify_password(NEW_PASSWORD, stored) and NEW_PASSWORD not in stored
    assert sent[-1][0] == "TradeFlux password changed" and NEW_PASSWORD not in str(sent)


async def test_a_wrong_username_gets_the_same_answer_but_no_code(reset_on):
    _, sent = reset_on
    async with _client() as c:
        wrong = await c.post("/api/auth/forgot", json={"username": "someone"})
        await asyncio.sleep(0)
        assert sent == []
        right = await c.post("/api/auth/forgot", json={"username": USER})
        assert wrong.status_code == right.status_code == 200 and wrong.json() == right.json()
        await asyncio.sleep(0)
        code = sent[-1][1].split("Reset code: ")[1].split("\n")[0]
        assert (await _reset(c, code, username="someone")).status_code == 400
        assert (await _reset(c, code)).status_code == 200               # that try didn't use it up


async def test_a_short_password_is_refused_without_using_up_the_code(reset_on):
    _, sent = reset_on
    async with _client() as c:
        code = await _request_code(c, sent)
        short = await _reset(c, code, password="short")
        assert short.status_code == 400 and "at least 10" in short.json()["detail"]
        assert (await _reset(c, code)).status_code == 200


async def test_guessing_the_code_kills_it_from_any_address(reset_on):
    _, sent = reset_on
    async with _client() as c:
        code = await _request_code(c, sent)
        for i in range(auth.RESET_MAX_TRIES):
            r = await c.post("/api/auth/reset", headers={"CF-Connecting-IP": f"10.0.0.{i}"},
                             json={"username": USER, "code": "WRONG", "new_password": NEW_PASSWORD})
            assert r.status_code == 400
        assert (await _reset(c, code)).status_code == 400
        assert (await _login(c)).status_code == 200                     # nothing changed


async def test_reset_requests_from_one_address_are_limited(reset_on):
    _, sent = reset_on
    async with _client() as c:
        for _ in range(auth.MAX_FAILURES):
            assert (await c.post("/api/auth/forgot", json={"username": USER})).status_code == 200
        assert (await c.post("/api/auth/forgot", json={"username": USER})).status_code == 429
        await asyncio.sleep(0)
    assert len(sent) == 1                                               # one a minute at most


async def test_being_locked_out_of_login_still_allows_a_reset(reset_on):
    _, sent = reset_on
    async with _client() as c:
        for _ in range(auth.MAX_FAILURES):
            await _login(c, password="nope")
        assert (await _login(c)).status_code == 429
        assert (await _reset(c, await _request_code(c, sent))).status_code == 200
        assert (await _login(c, password=NEW_PASSWORD)).status_code == 200


async def test_the_setup_script_takes_over_from_a_reset(reset_on, monkeypatch):
    _, sent = reset_on
    async with _client() as c:
        await _reset(c, await _request_code(c, sent))
        monkeypatch.setattr(settings, "DASHBOARD_PASSWORD_HASH", hash_password("set over ssh instead"))
        assert (await _login(c, password=NEW_PASSWORD)).status_code == 401
        assert (await _login(c, password="set over ssh instead")).status_code == 200


async def test_without_an_alert_channel_there_is_no_reset(login_on):
    async with _client() as c:
        for path, body in (("forgot", {"username": USER}),
                           ("reset", {"username": USER, "code": "X", "new_password": NEW_PASSWORD})):
            r = await c.post(f"/api/auth/{path}", json=body)
            assert r.status_code == 503 and "set_dashboard_password" in r.json()["detail"]


def test_reset_codes_expire_and_are_limited_per_hour(monkeypatch):
    clock = [1000.0]
    monkeypatch.setattr(auth.time, "monotonic", lambda: clock[0])
    codes = auth.ResetCodes()
    code = codes.issue()
    assert codes.issue() is None                                        # one a minute
    clock[0] += auth.RESET_CODE_MINUTES * 60
    assert codes.redeem(code) is False
    for _ in range(auth.RESET_MAX_CODES_PER_HOUR - 1):
        assert codes.issue()
        clock[0] += 61
    assert codes.issue() is None
    clock[0] += 3600
    assert codes.redeem(codes.issue()) is True
