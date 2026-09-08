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
