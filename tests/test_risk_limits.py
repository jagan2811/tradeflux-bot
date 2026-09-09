import pytest

from core.exceptions import RiskViolationError
from risk.limits import RiskEngine


@pytest.fixture
def engine():
    return RiskEngine(
        max_notional_per_order=2000.0,
        max_daily_drawdown_pct=0.05,
        max_concurrent_positions=2,
        max_aggregate_notional=3000.0,
    )


def test_valid_order_passes(engine):
    assert engine.validate_order("BTCUSDT", price=100.0, quantity=1.0) is True


def test_zero_or_negative_price_rejected(engine):
    with pytest.raises(RiskViolationError):
        engine.validate_order("BTCUSDT", price=0.0, quantity=1.0)


def test_notional_over_cap_rejected(engine):
    with pytest.raises(RiskViolationError):
        engine.validate_order("BTCUSDT", price=3000.0, quantity=1.0)  # notional 3000 > 2000 cap


def test_notional_below_exchange_minimum_rejected(engine):
    """
    Regression test: Binance Futures rejects any non-reduce-only order
    below $50 notional (error -4164, confirmed live) — previously this
    codebase only checked a maximum, so a strategy whose sizing isn't
    price-aware (e.g. EMACrossStrategy's hardcoded 0.01 units, ~$1
    notional on SOLUSDT) would sail through our own risk check only to
    be silently rejected by the exchange itself.
    """
    with pytest.raises(RiskViolationError):
        engine.validate_order("SOLUSDT", price=104.0, quantity=0.01)  # notional ~$1.04


def test_notional_at_exchange_minimum_passes(engine):
    assert engine.validate_order("BTCUSDT", price=50000.0, quantity=0.001) is True  # notional exactly 50


def test_concurrent_position_limit(engine):
    with pytest.raises(RiskViolationError):
        engine.validate_portfolio_exposure(open_position_count=2, current_aggregate_notional=0.0, new_order_notional=100.0)


def test_aggregate_notional_limit(engine):
    with pytest.raises(RiskViolationError):
        engine.validate_portfolio_exposure(open_position_count=0, current_aggregate_notional=2900.0, new_order_notional=200.0)


def test_within_all_limits_passes(engine):
    assert engine.validate_portfolio_exposure(open_position_count=1, current_aggregate_notional=1000.0, new_order_notional=500.0) is True


def test_drawdown_breach_raises(engine):
    with pytest.raises(RiskViolationError):
        engine.validate_account_drawdown(starting_balance=10000.0, current_equity=9000.0)  # 10% > 5% limit


def test_drawdown_within_limit_passes(engine):
    assert engine.validate_account_drawdown(starting_balance=10000.0, current_equity=9800.0) is True
