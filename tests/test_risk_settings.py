"""
Risk settings fail closed (#7 in SAFETY_AUDIT_2026-10-02_REVISED.md). The
engine used to keep its .env defaults for any Risk tab setting missing from
system_settings -- MAX_AGGREGATE_NOTIONAL_PCT=0.50, 10x equity in notional,
above the dashboard's own 30% maximum -- and took any saved value unchecked.
Now entries are refused until all three are set and in range.
"""
import math

import httpx
import pytest
from sqlalchemy import text

from apps.worker.monitor_loop import SystemMonitor
from apps.worker.trading_engine import TradingEngine, _RISK_SETTINGS_NOT_READ
from core.config.settings import settings
from core.exceptions import ConfigurationError
from core.models.enums import OrderSide, OrderType
from core.models.events import SignalEvent
from database.repository import TradingRepository
from risk.limits import RISK_SETTING_BOUNDS, RiskEngine, check_env_limits, risk_settings_problem
from tests.test_order_manager_integration import om  # noqa: F401 -- the fixture


def _env(**overrides):
    """.env-only limits at valid values, with `overrides`."""
    from types import SimpleNamespace
    values = {"MAX_NOTIONAL_PER_ORDER_PCT": 0.05, "MAX_RISK_PER_TRADE_PCT": 0.005, "MAX_DRAWDOWN_FROM_PEAK_PCT": 0.20}
    return SimpleNamespace(**{**values, **overrides})

_VALID = {"max_concurrent_positions": 50.0, "max_aggregate_notional_pct": 0.05, "max_daily_drawdown_pct": 0.10}


# --- The rule ---------------------------------------------------------------------------------

def test_valid_settings_have_no_problem():
    assert risk_settings_problem(_VALID) is None


@pytest.mark.parametrize("key, value, expected", [
    ("max_daily_drawdown_pct", None, "Daily loss limit isn't set"),
    ("max_aggregate_notional_pct", 0.50, "Max margin utilization is 0.5, outside 0.0025-0.3"),
    ("max_aggregate_notional_pct", 0.002, "Max margin utilization is 0.002, outside 0.0025-0.3"),
    ("max_concurrent_positions", 0.0, "Max concurrent trades is 0, outside 1-100"),
    ("max_daily_drawdown_pct", math.nan, "Daily loss limit is nan, outside 0.01-0.3"),
    ("max_daily_drawdown_pct", "ten", "Daily loss limit isn't set"),
])
def test_a_missing_or_out_of_range_setting_is_a_problem(key, value, expected):
    problem = risk_settings_problem({**_VALID, key: value})
    assert expected in problem and "New entries are blocked" in problem


@pytest.mark.parametrize("value, ok", [(0.05, True), (0.10, True), (0.0, False), (0.5, False)])
def test_the_per_order_limit_in_env_is_checked_at_start(value, ok):
    if ok:
        check_env_limits(_env(MAX_NOTIONAL_PER_ORDER_PCT=value))
    else:
        with pytest.raises(ConfigurationError, match="MAX_NOTIONAL_PER_ORDER_PCT"):
            check_env_limits(_env(MAX_NOTIONAL_PER_ORDER_PCT=value))


# --- The engine -------------------------------------------------------------------------------

class _OrderManager:
    risk_settings_block_reason = _RISK_SETTINGS_NOT_READ


class _RiskManager:
    def __init__(self):
        self.limits = RiskEngine(max_concurrent_positions=40, max_aggregate_notional_pct=0.50, max_daily_drawdown_pct=0.05)


@pytest.fixture
async def saved_settings(db_session):
    """Sets the three Risk tab rows (None deletes one) for a test; puts the old ones back after."""
    keys = list(RISK_SETTING_BOUNDS)
    before = dict((await db_session.execute(
        text("SELECT key, value FROM system_settings WHERE key = ANY(:keys)"), {"keys": keys})).fetchall())

    async def write(values):
        for key in keys:
            await db_session.execute(text("DELETE FROM system_settings WHERE key = :key"), {"key": key})
            if values.get(key) is not None:
                await db_session.execute(text("INSERT INTO system_settings (key, value) VALUES (:key, :value)"),
                                         {"key": key, "value": values[key]})
        await db_session.commit()

    yield write
    await write(before)


@pytest.fixture
def engine(monkeypatch):
    alerts = []

    async def capture(title, message, level="critical"):
        alerts.append(title)

    monkeypatch.setattr("apps.worker.trading_engine.send_alert", capture)
    engine = TradingEngine.__new__(TradingEngine)
    engine.order_manager = _OrderManager()
    engine.risk_manager = _RiskManager()
    engine.alerts = alerts
    return engine


async def test_entries_stay_blocked_while_a_setting_is_missing(engine, saved_settings):
    await saved_settings({**_VALID, "max_aggregate_notional_pct": None})
    await engine._load_risk_limits()

    assert "Max margin utilization isn't set" in engine.order_manager.risk_settings_block_reason
    assert engine.risk_manager.limits.max_aggregate_notional_pct == 0.50, "the .env default isn't traded on"
    assert engine.alerts == ["Risk settings missing or out of range -- entries blocked"]

    await engine._load_risk_limits()                 # same problem: no second alert
    assert len(engine.alerts) == 1


async def test_an_out_of_range_setting_is_refused_not_applied(engine, saved_settings):
    await saved_settings({**_VALID, "max_aggregate_notional_pct": 0.50})
    await engine._load_risk_limits()
    assert "outside 0.0025-0.3" in engine.order_manager.risk_settings_block_reason
    assert engine._risk_settings_problems()[0]["key"] == "risk_settings"


async def test_valid_settings_are_applied_and_entries_allowed(engine, saved_settings):
    await saved_settings(_VALID)
    await engine._load_risk_limits()

    limits = engine.risk_manager.limits
    assert engine.order_manager.risk_settings_block_reason is None
    assert (limits.max_concurrent_positions, limits.max_aggregate_notional_pct, limits.max_drawdown) == (50, 0.05, 0.10)
    assert engine.alerts == [], "the first read at start isn't a 'fixed' event"


async def test_fixing_a_setting_lifts_the_block_with_an_alert(engine, saved_settings):
    await saved_settings({**_VALID, "max_daily_drawdown_pct": None})
    await engine._load_risk_limits()
    await saved_settings(_VALID)
    await engine._load_risk_limits()

    assert engine.order_manager.risk_settings_block_reason is None
    assert engine.alerts[-1] == "Risk settings fixed -- entries allowed"


async def test_a_blocked_entry_creates_no_order(om, db_session):
    om.risk_settings_block_reason = "Risk settings need saving on the Risk tab (Daily loss limit isn't set)."
    outcome = await om.submit_entry(SignalEvent(
        strategy_id="TEST_STRAT", bot_id=999, symbol="BTCUSDT", side=OrderSide.BUY, order_type=OrderType.MARKET,
        suggested_quantity=1.0, suggested_price=100.0,
    ))
    assert outcome.client_order_id is None and "Daily loss limit isn't set" in outcome.blocked_reason
    rows = await TradingRepository(db_session).get_recent_orders(limit=20)
    assert not [o for o in rows if o.bot_id == 999]
    assert om.position_store.is_flat(999, "BTCUSDT")


# --- The monitor ------------------------------------------------------------------------------

@pytest.mark.parametrize("saved, env_default, expected", [
    (0.10, 0.05, 0.10),        # the Risk tab's value
    (None, 0.05, 0.05),        # missing: the .env default
    (5.0, 0.05, 0.05),         # 500% would never trigger the close-all
    (None, 0.0, 0.01),         # an .env default of 0 would close everything at once
    (None, 0.9, 0.30),
])
def test_the_monitor_checks_a_usable_daily_loss_limit(monkeypatch, saved, env_default, expected):
    monkeypatch.setattr(settings, "MAX_DAILY_DRAWDOWN_PCT", env_default)
    assert SystemMonitor()._drawdown_limit(saved) == pytest.approx(expected)


# --- The API ----------------------------------------------------------------------------------

async def test_the_api_refuses_a_value_outside_the_shared_bounds(monkeypatch):
    from apps.api.api_server import app
    monkeypatch.setattr(settings, "INTERNAL_API_KEY", "test-key")
    transport = httpx.ASGITransport(app=app, client=("127.0.0.1", 50000))
    async with httpx.AsyncClient(transport=transport, base_url="http://test", headers={"X-API-Key": "test-key"}) as c:
        response = await c.post("/api/settings/risk-limits", json={**_VALID, "max_aggregate_notional_pct": 0.31})
    assert response.status_code == 422


async def test_the_api_accepts_margin_in_quarter_percent_steps(monkeypatch):
    """The Risk tab's lowest Max Margin Utilization, 0.25%, saves (the engine
    then reads it back from the database)."""
    from apps.api.api_server import app, get_db_session

    class _Session:
        async def execute(self, *a, **k):
            return None
        async def commit(self):
            pass

    async def _session():
        yield _Session()

    monkeypatch.setattr(settings, "INTERNAL_API_KEY", "test-key")
    app.dependency_overrides[get_db_session] = _session
    try:
        transport = httpx.ASGITransport(app=app, client=("127.0.0.1", 50000))
        async with httpx.AsyncClient(transport=transport, base_url="http://test", headers={"X-API-Key": "test-key"}) as c:
            for margin in (0.0025, 0.0075):
                response = await c.post("/api/settings/risk-limits", json={**_VALID, "max_aggregate_notional_pct": margin})
                assert response.status_code == 200, (margin, response.text)
    finally:
        app.dependency_overrides.pop(get_db_session, None)
