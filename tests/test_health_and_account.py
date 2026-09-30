"""
Batch 15 (M7, M9 in the 2026-09-29 audit): /api/health lists in plain words
everything that stops the bot trading -- database, engine and monitor
heartbeats, the Binance fill stream, reconciliation, account settings -- and
the engine pauses entries when the Binance account is in hedge mode, or a
coin is on isolated margin.
"""
from types import SimpleNamespace

import httpx
import pytest
from sqlalchemy import text

import apps.worker.trading_engine as trading_engine
from apps.api.dependencies import get_db_session
from apps.worker.trading_engine import TradingEngine
from tests.test_order_manager_integration import _entry, om  # noqa: F401  (om is a fixture)


@pytest.fixture
async def health(db_session):
    from apps.api.api_server import app

    async def reset():
        await db_session.execute(text("DELETE FROM process_heartbeats WHERE process_name IN ('trading_engine', 'monitor_loop')"))
        await db_session.execute(text("DELETE FROM engine_health"))
        await db_session.commit()

    await reset()
    transport = httpx.ASGITransport(app=app, client=("127.0.0.1", 50000))
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        yield client, db_session, app
    app.dependency_overrides.clear()
    await reset()


async def _all_up(session, stream=True, account_problems="[]"):
    for name in ("trading_engine", "monitor_loop"):
        await session.execute(text("""
            INSERT INTO process_heartbeats (process_name, instance_id, started_at, updated_at, pid)
            VALUES (:n, 'test', NOW(), NOW(), 1)
        """), {"n": name})
    await session.execute(text("""
        INSERT INTO engine_health (id, instance_id, user_stream_connected, last_broker_reconcile_at, account_problems, updated_at)
        VALUES (1, 'test', :stream, NOW() AT TIME ZONE 'UTC', CAST(:problems AS JSONB), NOW() AT TIME ZONE 'UTC')
    """), {"stream": stream, "problems": account_problems})
    await session.commit()


async def test_health_names_the_processes_that_are_down(health):
    client, _, _ = health
    body = (await client.get("/api/health")).json()
    keys = {p["key"] for p in body["problems"]}
    assert body["status"] == "degraded"
    assert {"trading_engine", "monitor_loop"} <= keys
    assert any("The trading engine isn't running" in p["text"] for p in body["problems"])


async def test_health_is_clean_when_everything_is_up(health):
    client, session, _ = health
    await _all_up(session)
    body = (await client.get("/api/health")).json()
    assert body["problems"] == [] and body["status"] == "ok"
    assert body["user_stream_connected"] is True and body["reconcile_age_seconds"] < 60


async def test_health_reports_a_disconnected_stream_and_account_problems(health):
    client, session, _ = health
    await _all_up(session, stream=False, account_problems='[{"key": "hedge_mode", "text": "Binance account is in hedge mode."}]')
    keys = {p["key"] for p in (await client.get("/api/health")).json()["problems"]}
    assert keys == {"user_stream", "hedge_mode"}


async def test_health_reports_an_unreachable_database(health):
    client, _, app = health

    class DeadSession:
        async def execute(self, *args, **kwargs):
            raise ConnectionRefusedError("[WinError 1225] The remote computer refused the network connection")

    async def dead_db():
        yield DeadSession()

    app.dependency_overrides[get_db_session] = dead_db
    body = (await client.get("/api/health")).json()
    assert body["db_ok"] is False
    assert [p["key"] for p in body["problems"]] == ["database"]


# --- Account modes -------------------------------------------------------------------

def _engine(modes):
    async def get_account_modes():
        return modes

    engine = SimpleNamespace(
        broker=SimpleNamespace(get_account_modes=get_account_modes),
        order_manager=SimpleNamespace(account_block_reason=None, blocked_symbols={}),
        active_strategies=[SimpleNamespace(symbol="BTCUSDT"), SimpleNamespace(symbol="ETHUSDT")],
        _account_problems=[],
    )
    engine.check = lambda: TradingEngine._check_account_modes(engine)
    return engine


async def test_hedge_mode_and_isolated_margin_pause_entries_and_alert_once(monkeypatch):
    alerts = []

    async def capture(title, message, level="critical"):
        alerts.append(message)

    monkeypatch.setattr(trading_engine, "send_alert", capture)
    engine = _engine((True, {"BTCUSDT": "isolated", "ETHUSDT": "cross"}))

    await engine.check()
    assert "hedge mode" in engine.order_manager.account_block_reason
    assert set(engine.order_manager.blocked_symbols) == {"BTCUSDT"}
    assert {p["key"] for p in engine._account_problems} == {"hedge_mode", "isolated_margin"}
    assert len(alerts) == 2

    await engine.check()
    assert len(alerts) == 2, "alerted when found, not on every check"

    engine.broker.get_account_modes = _engine((False, {"BTCUSDT": "cross", "ETHUSDT": "cross"})).broker.get_account_modes
    await engine.check()
    assert engine.order_manager.account_block_reason is None and engine.order_manager.blocked_symbols == {}
    assert engine._account_problems == []


async def test_paper_mode_has_no_account_to_check():
    engine = _engine(None)
    await engine.check()
    assert engine._account_problems == [] and engine.order_manager.account_block_reason is None


async def test_order_manager_honours_the_account_blocks(om):
    om.account_block_reason = "Binance account is in hedge mode (the bot needs one-way mode)"
    assert (await om.submit_entry(_entry("ZZEXP5USDT"))).blocked_reason == om.account_block_reason

    om.account_block_reason = None
    om.blocked_symbols = {"ZZEXP6USDT": "isolated margin on this coin (the bot needs cross margin)"}
    assert (await om.submit_entry(_entry("ZZEXP6USDT"))).blocked_reason.startswith("isolated margin")


async def test_a_just_started_engine_is_not_flagged_for_reconciling_yet(health):
    client, session, _ = health
    await _all_up(session)
    await session.execute(text("UPDATE engine_health SET last_broker_reconcile_at = NULL"))
    await session.commit()
    assert (await client.get("/api/health")).json()["problems"] == [], "fresh engine: still inside the startup grace"

    await session.execute(text(
        "UPDATE process_heartbeats SET started_at = NOW() - INTERVAL '10 minutes' WHERE process_name = 'trading_engine'"
    ))
    await session.commit()
    keys = {p["key"] for p in (await client.get("/api/health")).json()["problems"]}
    assert keys == {"reconcile"}, "running for 10 minutes and never reconciled: flagged"

