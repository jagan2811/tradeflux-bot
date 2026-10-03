"""
The emergency stop end to end against the test database: requests and the
entry block commit together, the order manager refuses to send an entry
once the block is in the database (even before the engine has heard about
it), close-all keeps a position's protective orders until its close fills,
and the API reports failures instead of claiming the stop is active.
"""
import asyncio

import httpx
import pytest
from sqlalchemy import text

from core.config.settings import settings
from core.models.enums import ExitReason, OrderStatus
from database.repository import TradingRepository
from risk import emergency_events
from tests.test_order_manager_integration import _drain, _entry, _hold_fills, om  # noqa: F401  (om is a fixture)


async def _reset_emergency_state(session):
    await session.execute(text("DELETE FROM emergency_events"))
    await session.execute(text("DELETE FROM process_heartbeats WHERE process_name = 'trading_engine'"))
    await session.execute(text("DELETE FROM engine_health"))
    await session.execute(text("""
        INSERT INTO system_flags (key, value) VALUES ('kill_switch_active', FALSE)
        ON CONFLICT (key) DO UPDATE SET value = FALSE
    """))
    await session.commit()


@pytest.fixture
async def clean(db_session):
    await _reset_emergency_state(db_session)
    yield db_session
    await _reset_emergency_state(db_session)


@pytest.fixture
async def api(clean, monkeypatch):
    from apps.api.api_server import app

    monkeypatch.setattr(settings, "INTERNAL_API_KEY", "test-key")
    transport = httpx.ASGITransport(app=app, client=("127.0.0.1", 50000))
    async with httpx.AsyncClient(transport=transport, base_url="http://test", headers={"X-API-Key": "test-key"}) as client:
        yield client


# --- Request log ------------------------------------------------------------

async def test_a_request_and_the_entry_block_commit_together(clean):
    event_id = await emergency_events.request_action(clean, emergency_events.HALT, "dashboard")

    assert await emergency_events.kill_switch_flag(clean) is True
    [event] = await emergency_events.open_events(clean)
    assert (event["id"], event["action"], event["status"]) == (event_id, "halt", "requested")

    await emergency_events.request_action(clean, emergency_events.RESUME, "dashboard")
    assert await emergency_events.kill_switch_flag(clean) is False


async def test_monitor_asks_for_close_all_once_per_day(clean):
    from apps.worker.monitor_loop import SystemMonitor

    since = SystemMonitor._trading_day_start_utc()
    assert await emergency_events.close_all_requested_since(clean, since) is False
    await emergency_events.request_action(clean, emergency_events.CLOSE_ALL, "drawdown_monitor")
    assert await emergency_events.close_all_requested_since(clean, since) is True


# --- Order manager ------------------------------------------------------------

async def test_entry_is_not_sent_once_the_block_is_in_the_database(om, clean, monkeypatch):
    sent = []
    real_place = om.broker.place_order

    async def spy(*args, **kwargs):
        sent.append(kwargs.get("client_order_id"))
        return await real_place(*args, **kwargs)

    monkeypatch.setattr(om.broker, "place_order", spy)
    # The dashboard committed the stop; this engine hasn't processed it yet.
    await emergency_events.request_action(clean, emergency_events.HALT, "dashboard")
    assert om.risk_manager.kill_switch.is_active is False

    outcome = await om.submit_entry(_entry("ZZEXP0USDT"))

    assert outcome.blocked_reason == "emergency stop active"
    assert sent == []
    order = (await TradingRepository(clean).get_recent_orders(limit=5))[0]
    assert order.bot_id == 999 and order.status == OrderStatus.CANCELED
    assert om.position_store.committed_count() == 0          # reservation released


async def test_close_all_keeps_protective_orders_until_the_close_fills(om, clean, monkeypatch):
    await om.submit_entry(_entry("BTCUSDT"))
    await _drain(om.broker)
    await asyncio.sleep(0.1)
    snap = om.position_store.get(999, "BTCUSDT")
    assert snap is not None

    release = _hold_fills(om, monkeypatch)
    await om._flatten_position(snap, ExitReason.KILL_SWITCH, keep_protection=True)

    repo = TradingRepository(clean)
    brackets = [o for o in await repo.get_open_orders(symbol="BTCUSDT") if o.position_id == snap.id and o.leg in ("TP", "SL")]
    assert {o.leg for o in brackets} == {"TP", "SL"}, "protective orders must stay until the close fills"

    release.set()
    await _drain(om.broker)
    await asyncio.sleep(0.1)
    clean.expire_all()
    assert om.position_store.get(999, "BTCUSDT") is None
    still_open = [o for o in await repo.get_open_orders(symbol="BTCUSDT") if o.position_id == snap.id]
    assert still_open == [], "the close's fill cancels the leftover brackets"


# --- API ----------------------------------------------------------------------

async def test_stop_endpoint_blocks_entries_and_stops_every_bot(api, clean):
    res = await api.post("/api/emergency-stop")

    assert res.status_code == 200 and res.json()["status"] == "entries_stopped"
    assert await emergency_events.kill_switch_flag(clean) is True
    running = (await clean.execute(text("SELECT COUNT(*) FROM bot_status WHERE status <> 'Stopped'"))).scalar()
    assert running == 0
    status = (await api.get("/api/emergency/status")).json()
    assert status["active"] is True and status["latest"]["action"] == "halt"
    assert status["engine_online"] is False


async def test_stop_endpoint_reports_a_database_failure(api, clean, monkeypatch):
    async def broken(*args, **kwargs):
        raise RuntimeError("connection refused")

    monkeypatch.setattr(emergency_events, "request_action", broken)
    res = await api.post("/api/emergency-stop")

    assert res.status_code == 503
    assert "Nothing changed" in res.json()["detail"]
    assert await emergency_events.kill_switch_flag(clean) is False


async def test_close_all_needs_the_typed_confirmation(api, clean):
    res = await api.post("/api/emergency/close-all", json={"confirm": "yes"})
    assert res.status_code == 400
    assert await emergency_events.open_events(clean) == []

    res = await api.post("/api/emergency/close-all", json={"confirm": "close"})
    assert res.status_code == 200
    [event] = await emergency_events.open_events(clean)
    assert event["action"] == "close_all"


async def test_resume_is_refused_while_the_engine_is_down(api, clean):
    await api.post("/api/emergency-stop")

    res = await api.post("/api/emergency-reset")

    assert res.status_code == 409
    checks = {c["key"]: c for c in res.json()["detail"]["checks"]}
    assert checks["engine"]["ok"] is False
    assert await emergency_events.kill_switch_flag(clean) is True


async def test_resume_goes_through_when_every_check_passes(api, clean):
    await api.post("/api/emergency-stop")
    await clean.execute(text("""
        INSERT INTO process_heartbeats (process_name, instance_id, started_at, updated_at, pid)
        VALUES ('trading_engine', 'test', NOW() AT TIME ZONE 'UTC', NOW() AT TIME ZONE 'UTC', 1)
    """))
    await clean.execute(text("""
        INSERT INTO engine_health (id, instance_id, user_stream_connected, last_broker_reconcile_at, updated_at)
        VALUES (1, 'test', TRUE, NOW() AT TIME ZONE 'UTC', NOW() AT TIME ZONE 'UTC')
    """))
    await clean.execute(text("UPDATE emergency_events SET status = 'completed'"))
    await clean.commit()

    res = await api.post("/api/emergency-reset")

    assert res.status_code == 200, res.json()
    assert await emergency_events.kill_switch_flag(clean) is False


async def test_resume_right_after_an_engine_start_says_to_wait(api, clean):
    # 3 Oct 2026: Resume pressed 40 s after the engine restarted was refused
    # with "orders haven't been reconciled in the last 2 minutes" -- the
    # engine just hadn't checked with Binance yet.
    await api.post("/api/emergency-stop")
    await clean.execute(text("""
        INSERT INTO process_heartbeats (process_name, instance_id, started_at, updated_at, pid)
        VALUES ('trading_engine', 'test', NOW() AT TIME ZONE 'UTC', NOW() AT TIME ZONE 'UTC', 1)
    """))
    await clean.execute(text("""
        INSERT INTO engine_health (id, instance_id, user_stream_connected, last_broker_reconcile_at, updated_at)
        VALUES (1, 'test', TRUE, NULL, NOW() AT TIME ZONE 'UTC')
    """))
    await clean.commit()

    res = await api.post("/api/emergency-reset")

    assert res.status_code == 409
    checks = {c["key"]: c for c in res.json()["detail"]["checks"]}
    assert checks["reconcile"]["ok"] is False and "just started" in checks["reconcile"]["text"]


async def test_the_broker_sweep_runs_as_soon_as_its_loop_starts(monkeypatch):
    from apps.worker.trading_engine import TradingEngine
    engine = TradingEngine.__new__(TradingEngine)
    engine.is_running = True
    sweeps = []

    class _OM:
        async def reconcile_broker_state(self):
            sweeps.append(1)

    engine.order_manager = _OM()
    monkeypatch.setattr("apps.worker.trading_engine.settings.BROKER_RECONCILE_INTERVAL_SECONDS", 3600)
    loop = asyncio.create_task(engine._periodic_broker_reconciliation())
    await asyncio.sleep(0.2)
    loop.cancel()
    assert sweeps == [1], "swept before the first wait, not an interval later"
