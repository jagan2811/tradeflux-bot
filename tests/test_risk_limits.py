import pytest

from core.exceptions import RiskViolationError
from risk.limits import RiskEngine

# Chosen so pct * baseline reproduces the exact dollar thresholds this
# suite's assertions were originally written against (10% * 20000 = 2000
# per-order cap, 15% * 20000 = 3000 aggregate cap) -- the percentages
# themselves aren't meaningful here, only baseline * pct is.
BASELINE = 20000.0


@pytest.fixture
def engine():
    return RiskEngine(
        max_notional_per_order_pct=0.10,
        max_daily_drawdown_pct=0.05,
        max_concurrent_positions=2,
        max_aggregate_notional_pct=0.15,
    )


def test_valid_order_passes(engine):
    assert engine.validate_order("BTCUSDT", price=100.0, quantity=1.0, equity_baseline=BASELINE) is True


def test_zero_or_negative_price_rejected(engine):
    with pytest.raises(RiskViolationError):
        engine.validate_order("BTCUSDT", price=0.0, quantity=1.0, equity_baseline=BASELINE)


def test_notional_over_cap_rejected(engine):
    with pytest.raises(RiskViolationError):
        engine.validate_order("BTCUSDT", price=3000.0, quantity=1.0, equity_baseline=BASELINE)  # notional 3000 > 2000 cap (10% of 20000)


def test_notional_below_exchange_minimum_rejected(engine):
    """
    Regression test: Binance Futures rejects any non-reduce-only order
    below $50 notional (error -4164, confirmed live) — previously this
    codebase only checked a maximum, so a strategy whose sizing isn't
    price-aware (e.g. EMACrossStrategy's hardcoded 0.01 units, ~$1
    notional on SOLUSDT) would sail through our own risk check only to
    be silently rejected by the exchange itself. This minimum stays a
    fixed dollar amount (not a percentage) -- it's an exchange constraint,
    not a risk-sizing choice.
    """
    with pytest.raises(RiskViolationError):
        engine.validate_order("SOLUSDT", price=104.0, quantity=0.01, equity_baseline=BASELINE)  # notional ~$1.04


def test_notional_at_exchange_minimum_passes(engine):
    assert engine.validate_order("BTCUSDT", price=50000.0, quantity=0.001, equity_baseline=BASELINE) is True  # notional exactly 50


def test_concurrent_position_limit(engine):
    with pytest.raises(RiskViolationError):
        engine.validate_portfolio_exposure(open_position_count=2, current_aggregate_notional=0.0, new_order_notional=100.0, equity_baseline=BASELINE)


def test_aggregate_notional_limit(engine):
    with pytest.raises(RiskViolationError):
        engine.validate_portfolio_exposure(open_position_count=0, current_aggregate_notional=2900.0, new_order_notional=200.0, equity_baseline=BASELINE)  # 3100 > 3000 cap (15% of 20000)


def test_within_all_limits_passes(engine):
    assert engine.validate_portfolio_exposure(open_position_count=1, current_aggregate_notional=1000.0, new_order_notional=500.0, equity_baseline=BASELINE) is True


def test_aggregate_cap_scales_with_equity_baseline(engine):
    """
    The whole point of switching to percentages: the same 15% cap allows
    a larger aggregate notional against a bigger baseline, and a smaller
    one against a smaller baseline -- a fixed dollar cap couldn't do this.
    """
    assert engine.validate_portfolio_exposure(open_position_count=0, current_aggregate_notional=0.0, new_order_notional=5900.0, equity_baseline=40000.0) is True  # 5900 < 15% of 40000 (6000)
    with pytest.raises(RiskViolationError):
        engine.validate_portfolio_exposure(open_position_count=0, current_aggregate_notional=0.0, new_order_notional=1600.0, equity_baseline=10000.0)  # 1600 > 15% of 10000 (1500)


def test_drawdown_breach_raises(engine):
    with pytest.raises(RiskViolationError):
        engine.validate_account_drawdown(starting_balance=10000.0, current_equity=9000.0)  # 10% > 5% limit


def test_drawdown_within_limit_passes(engine):
    assert engine.validate_account_drawdown(starting_balance=10000.0, current_equity=9800.0) is True
