"""
The drawdown-from-peak limit (#8 in SAFETY_AUDIT_2026-10-02_REVISED.md). The
daily loss limit starts over at midnight, so losing days compounded with
nothing to stop them. Once equity falls MAX_DRAWDOWN_FROM_PEAK_PCT below its
highest point, entries are blocked until the limit is reset from the Risk tab.
"""
import httpx
import pytest
from sqlalchemy import text

import apps.worker.monitor_loop as monitor_loop
from apps.worker.monitor_loop import SystemMonitor
from core.config.settings import settings
from core.models.enums import OrderSide, OrderStatus, OrderType
from core.models.events import SignalEvent
from database.repository import TradingRepository
from risk import peak_drawdown
from risk.peak_drawdown import breaches, drawdown_from_peak
from tests.test_limit_orders_live import _settle
from tests.test_order_manager_integration import om  # noqa: F401 -- the fixture

_KEYS = (peak_drawdown.PEAK_KEY, peak_drawdown.PEAK_AT_KEY, peak_drawdown.BREACHED_AT_KEY, peak_drawdown.LIMIT_KEY)


# --- The rule ---------------------------------------------------------------------------------

def test_drawdown_is_measured_from_the_peak():
    assert drawdown_from_peak(10_000.0, 8_000.0) == pytest.approx(0.20)
    assert drawdown_from_peak(10_000.0, 12_000.0) == 0.0
    assert drawdown_from_peak(None, 8_000.0) == 0.0
    assert breaches(10_000.0, 8_000.0, 0.20) and not breaches(10_000.0, 8_100.0, 0.20)


# --- The shared state -------------------------------------------------------------------------

@pytest.fixture
async def clean_state(db_session, monkeypatch):
    """No peak and no breach for the test; whatever was there is put back after."""
    monkeypatch.setattr(settings, "MAX_DRAWDOWN_FROM_PEAK_PCT", 0.20)
    saved = dict((await db_session.execute(text(
        "SELECT key, value FROM system_settings WHERE key = ANY(:keys)"), {"keys": list(_KEYS)})).fetchall())
    flag = (await db_session.execute(text(
        "SELECT value FROM system_flags WHERE key = :k"), {"k": peak_drawdown.BREACHED_FLAG})).scalar()

    async def wipe():
        await db_session.execute(text("DELETE FROM system_settings WHERE key = ANY(:keys)"), {"keys": list(_KEYS)})
        await db_session.execute(text("DELETE FROM system_flags WHERE key = :k"), {"k": peak_drawdown.BREACHED_FLAG})
        await db_session.commit()

    await wipe()
    yield db_session
    await wipe()
    for key, value in saved.items():
        await db_session.execute(text("INSERT INTO system_settings (key, value) VALUES (:k, :v)"), {"k": key, "v": value})
    if flag is not None:
        await db_session.execute(text("INSERT INTO system_flags (key, value) VALUES (:k, :v)"),
                                 {"k": peak_drawdown.BREACHED_FLAG, "v": flag})
    await db_session.commit()


async def test_the_peak_only_ever_rises(clean_state):
    session = clean_state
    assert await peak_drawdown.raise_peak(session, 10_000.0) == 10_000.0
    assert await peak_drawdown.raise_peak(session, 9_000.0) == 10_000.0
    assert await peak_drawdown.raise_peak(session, 11_000.0) == 11_000.0
    state = await peak_drawdown.read_state(session)
    assert state["peak"] == 11_000.0 and state["peak_at"] and state["breached"] is False


# --- The monitor ------------------------------------------------------------------------------

@pytest.fixture
def alerts(monkeypatch):
    titles = []

    async def capture(title, message, level="critical"):
        titles.append(title)

    monkeypatch.setattr(monitor_loop, "send_alert", capture)
    return titles


async def test_the_monitor_blocks_entries_once_equity_falls_past_the_limit(clean_state, alerts):
    session, monitor = clean_state, SystemMonitor()
    await monitor._check_peak_drawdown(session, 10_000.0)
    await monitor._check_peak_drawdown(session, 8_100.0)          # 19%: still fine
    assert (await peak_drawdown.read_state(session))["breached"] is False

    await monitor._check_peak_drawdown(session, 7_900.0)          # 21%
    await monitor._check_peak_drawdown(session, 7_800.0)
    state = await peak_drawdown.read_state(session)
    assert state["breached"] is True and state["breached_at"]
    assert alerts == ["Drawdown limit hit -- entries blocked"], "alerted once"

    await monitor._check_peak_drawdown(session, 9_500.0)          # recovering doesn't lift it
    assert (await peak_drawdown.read_state(session))["breached"] is True


async def test_a_reset_lifts_the_block_and_starts_the_peak_over(clean_state, alerts):
    session = clean_state
    await peak_drawdown.raise_peak(session, 10_000.0)
    await peak_drawdown.mark_breached(session)
    await peak_drawdown.reset(session, 7_900.0)
    state = await peak_drawdown.read_state(session)
    assert state["breached"] is False and state["peak"] == 7_900.0 and state["breached_at"] is None


# --- The engine -------------------------------------------------------------------------------

def _signal():
    return SignalEvent(strategy_id="TEST_STRAT", bot_id=999, symbol="BTCUSDT", side=OrderSide.BUY,
                       order_type=OrderType.MARKET, suggested_quantity=0.5, suggested_price=100.0)


@pytest.fixture
def equity_now(om, monkeypatch):
    values = {"current": 10_000.0}

    async def current():
        return values["current"]

    async def baseline():
        return 10_000.0

    monkeypatch.setattr(om, "_get_current_equity", current)
    monkeypatch.setattr(om, "_get_daily_equity_baseline", baseline)
    monkeypatch.setattr(settings, "MAX_DRAWDOWN_FROM_PEAK_PCT", 0.20)
    return values


async def test_the_engine_refuses_entries_past_the_limit_even_without_the_monitor(om, equity_now):
    om.equity_peak = 10_000.0
    equity_now["current"] = 7_900.0
    outcome = await om.submit_entry(_signal())
    assert outcome.client_order_id is None and "21.0% below its peak" in outcome.blocked_reason


async def test_the_engine_refuses_entries_while_the_limit_is_flagged(om, equity_now):
    om.equity_peak, om.peak_drawdown_breached = 10_000.0, True
    outcome = await om.submit_entry(_signal())
    assert outcome.client_order_id is None and "until it's reset on the Risk tab" in outcome.blocked_reason


async def test_entries_go_through_within_the_limit(om, equity_now):
    om.equity_peak = 10_000.0
    equity_now["current"] = 9_000.0
    assert (await om.submit_entry(_signal())).client_order_id is not None
    await _settle(om.broker)            # let the paper fill finish here, not during the next test


async def test_the_flag_in_the_database_stops_an_entry_before_it_is_sent(om, db_session, equity_now, clean_state):
    await peak_drawdown.mark_breached(db_session)                   # the engine hasn't read it yet
    outcome = await om.submit_entry(_signal())
    assert outcome.blocked_reason == "drawdown-from-peak limit hit"
    rows = await TradingRepository(db_session).get_recent_orders(limit=20)
    assert [o.status for o in rows if o.bot_id == 999 and o.leg == "ENTRY"] == [OrderStatus.CANCELED]


# --- The API ----------------------------------------------------------------------------------

@pytest.fixture
async def api(monkeypatch):
    from apps.api.api_server import app
    monkeypatch.setattr(settings, "INTERNAL_API_KEY", "test-key")
    transport = httpx.ASGITransport(app=app, client=("127.0.0.1", 50000))
    async with httpx.AsyncClient(transport=transport, base_url="http://test", headers={"X-API-Key": "test-key"}) as c:
        yield c


async def test_the_dashboard_shows_the_limit_and_its_reset_lifts_it(api, clean_state):
    session = clean_state
    await peak_drawdown.raise_peak(session, 1_000_000.0)
    await peak_drawdown.mark_breached(session)

    view = (await api.get("/api/risk/drawdown-from-peak")).json()
    assert view["breached"] is True and view["peak"] == 1_000_000.0 and view["limit_pct"] == 0.20
    assert view["drawdown_pct"] > 0.20
    problems = (await api.get("/api/health")).json()["problems"]
    assert any(p["key"] == "peak_drawdown" for p in problems)
    checks = (await api.get("/api/emergency/status", params={"checks": "true"})).json()["checks"]
    assert any(c["key"] == "peak_drawdown" and c["ok"] is False for c in checks)

    reset = await api.post("/api/risk/drawdown-from-peak/reset")
    assert reset.status_code == 200
    view = reset.json()
    assert view["breached"] is False and view["peak"] == pytest.approx(view["equity"]) and view["drawdown_pct"] == 0.0


async def test_the_reset_needs_the_api_key(api, clean_state):
    response = await api.post("/api/risk/drawdown-from-peak/reset", headers={"X-API-Key": "wrong"})
    assert response.status_code == 401


# --- The limit, set on the Risk tab -----------------------------------------------------------

@pytest.mark.parametrize("saved, expected", [
    (0.10, 0.10), (0.05, 0.05), (0.50, 0.50),            # in range: the Risk tab's
    (None, 0.20), (0.04, 0.20), (0.9, 0.20),              # unset or out of range: .env's
    (float("nan"), 0.20), ("junk", 0.20),
])
def test_the_limit_in_force_is_the_risk_tabs_only_when_it_is_in_range(monkeypatch, saved, expected):
    monkeypatch.setattr(settings, "MAX_DRAWDOWN_FROM_PEAK_PCT", 0.20)
    assert peak_drawdown.effective_limit(saved) == expected


async def test_the_monitor_blocks_at_the_risk_tabs_limit(clean_state, alerts):
    session = clean_state
    await peak_drawdown.set_limit(session, 0.10)
    monitor = SystemMonitor()
    await monitor._check_peak_drawdown(session, 10_000.0)
    await monitor._check_peak_drawdown(session, 8_900.0)          # 11%: fine at .env's 20%, not at 10%
    state = await peak_drawdown.read_state(session)
    assert state["breached"] and state["limit"] == 0.10
    assert alerts == ["Drawdown limit hit -- entries blocked"]


async def test_the_engine_refuses_entries_at_the_limit_it_was_given(om, equity_now):
    om.equity_peak, om.peak_drawdown_limit = 10_000.0, 0.10
    equity_now["current"] = 8_900.0
    outcome = await om.submit_entry(_signal())
    assert outcome.client_order_id is None and "past the 10% drawdown limit" in outcome.blocked_reason


async def test_the_dashboard_sets_the_limit_within_its_range(api, clean_state):
    view = (await api.get("/api/risk/drawdown-from-peak")).json()
    assert view["limit_pct"] == 0.20 and view["limit_set_on_dashboard"] is False
    assert (view["limit_min_pct"], view["limit_max_pct"]) == (0.05, 0.50)

    saved = await api.post("/api/risk/drawdown-from-peak/limit", json={"limit_pct": 0.15})
    assert saved.status_code == 200
    assert saved.json()["limit_pct"] == 0.15 and saved.json()["limit_set_on_dashboard"] is True
    assert (await api.get("/api/risk/drawdown-from-peak")).json()["limit_pct"] == 0.15

    for bad in (0.04, 0.51, -1):
        assert (await api.post("/api/risk/drawdown-from-peak/limit", json={"limit_pct": bad})).status_code == 422
    denied = await api.post("/api/risk/drawdown-from-peak/limit", json={"limit_pct": 0.3}, headers={"X-API-Key": "wrong"})
    assert denied.status_code == 401
    assert (await api.get("/api/risk/drawdown-from-peak")).json()["limit_pct"] == 0.15


async def test_raising_the_limit_does_not_lift_a_block(api, clean_state):
    await peak_drawdown.raise_peak(clean_state, 1_000_000.0)
    await peak_drawdown.mark_breached(clean_state)
    view = (await api.post("/api/risk/drawdown-from-peak/limit", json={"limit_pct": 0.50})).json()
    assert view["limit_pct"] == 0.50 and view["breached"] is True
