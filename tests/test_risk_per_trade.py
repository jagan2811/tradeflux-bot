"""
The per-trade loss cap (N3 in SAFETY_AUDIT_2026-10-02_REVISED.md). Sizes are a
fixed amount per bot, so how much a stopped trade lost depended only on the
coin's volatility. An entry that would lose more than MAX_RISK_PER_TRADE_PCT
of equity at its stop-loss is now shrunk to fit; it is never enlarged.
"""
import pytest
from sqlalchemy import text

from core.config.settings import settings
from core.exceptions import ConfigurationError
from core.models.enums import OrderSide, OrderType
from core.models.events import SignalEvent
from database.repository import TradingRepository
from risk.limits import check_env_limits
from risk.position_rules import max_quantity_for_risk
from tests.test_limit_orders_live import _settle
from tests.test_order_manager_integration import om  # noqa: F401 -- the fixture


def _env(**overrides):
    """.env-only limits at valid values, with `overrides`."""
    from types import SimpleNamespace
    values = {"MAX_NOTIONAL_PER_ORDER_PCT": 0.05, "MAX_RISK_PER_TRADE_PCT": 0.005, "MAX_DRAWDOWN_FROM_PEAK_PCT": 0.20}
    return SimpleNamespace(**{**values, **overrides})


# --- The rule ---------------------------------------------------------------------------------

def test_the_quantity_that_loses_exactly_the_cap_at_the_stop():
    # 0.5% of $10,000 = $50; per unit: $5 to the stop + 0.08% round-trip fee on $100.
    assert max_quantity_for_risk(100.0, 95.0, 10_000.0, 0.005) == pytest.approx(50 / 5.08)
    assert max_quantity_for_risk(100.0, 105.0, 10_000.0, 0.005) == pytest.approx(50 / 5.08), "a short's stop sits above"


def test_without_a_stop_there_is_nothing_to_cap():
    assert max_quantity_for_risk(100.0, None, 10_000.0, 0.005) is None


@pytest.mark.parametrize("value, ok", [(0.005, True), (0.02, True), (0.0, False), (0.05, False)])
def test_the_setting_is_checked_at_start(value, ok):
    if ok:
        check_env_limits(_env(MAX_RISK_PER_TRADE_PCT=value))
    else:
        with pytest.raises(ConfigurationError, match="MAX_RISK_PER_TRADE_PCT"):
            check_env_limits(_env(MAX_RISK_PER_TRADE_PCT=value))


# --- The engine (bot 999: stop-loss 5%, take-profit 10%) --------------------------------------

@pytest.fixture
async def equity(om, monkeypatch):
    """Today's starting equity and the current equity the entry is checked against."""
    values = {"baseline": 10_000.0, "current": 9_000.0}

    async def baseline():
        return values["baseline"]

    async def current():
        return values["current"]

    monkeypatch.setattr(om, "_get_daily_equity_baseline", baseline)
    monkeypatch.setattr(om, "_get_current_equity", current)
    monkeypatch.setattr(settings, "MAX_RISK_PER_TRADE_PCT", 0.005)
    yield values
    await _settle(om.broker)            # a paper fill finishes inside its own test, never during the next one


def _signal(qty):
    return SignalEvent(strategy_id="TEST_STRAT", bot_id=999, symbol="BTCUSDT", side=OrderSide.BUY,
                       order_type=OrderType.MARKET, suggested_quantity=qty, suggested_price=100.0)


async def _entry_quantity(db_session):
    rows = await TradingRepository(db_session).get_recent_orders(limit=20)
    return [o for o in rows if o.bot_id == 999 and o.leg == "ENTRY"][0].quantity


async def test_an_entry_that_would_lose_too_much_is_shrunk(om, db_session, equity):
    outcome = await om.submit_entry(_signal(100.0))       # $10,000 notional, 5% stop: ~$508 at risk
    assert outcome.client_order_id is not None
    # The lower of the two equities: 0.5% of $9,000 = $45.
    assert await _entry_quantity(db_session) == pytest.approx(45 / 5.08)


async def test_a_small_entry_is_left_alone(om, db_session, equity):
    await om.submit_entry(_signal(1.0))                   # ~$5 at risk
    assert await _entry_quantity(db_session) == pytest.approx(1.0)


async def test_a_bot_without_a_stop_loss_is_left_to_the_notional_caps(om, db_session, equity):
    await db_session.execute(text("UPDATE bot_configs SET stop_loss_enabled = FALSE WHERE bot_id = 999"))
    await db_session.commit()
    try:
        await om.submit_entry(_signal(100.0))
        assert await _entry_quantity(db_session) == pytest.approx(100.0)
    finally:
        await db_session.execute(text("UPDATE bot_configs SET stop_loss_enabled = TRUE WHERE bot_id = 999"))
        await db_session.commit()


async def test_an_entry_too_risky_even_at_the_exchange_minimum_is_refused(om, db_session, equity):
    equity.update(baseline=10.0, current=10.0)            # $0.05 allowed: under the $5 minimum order
    outcome = await om.submit_entry(_signal(100.0))
    assert outcome.client_order_id is None and "exchange minimum" in outcome.blocked_reason
    rows = await TradingRepository(db_session).get_recent_orders(limit=20)
    assert not [o for o in rows if o.bot_id == 999]
