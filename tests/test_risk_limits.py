import pytest

from core.exceptions import RiskViolationError
from risk.limits import RiskEngine

# Chosen so pct * (baseline * leverage) reproduces the exact dollar
# thresholds this suite's assertions were originally written against
# (10% * (20000 * 1x) = 2000 per-order cap, 15% * (20000 * 1x) = 3000
# aggregate cap) -- the percentages themselves aren't meaningful here,
# only baseline * leverage * pct is. LEVERAGE=1.0 keeps that math exactly
# as before for tests that aren't specifically about leverage scaling.
BASELINE = 20000.0
LEVERAGE = 1.0
MIN_NOTIONAL = 50.0  # exchange minimum for the test's symbol, per-call now


@pytest.fixture
def engine():
    return RiskEngine(
        max_notional_per_order_pct=0.10,
        max_daily_drawdown_pct=0.05,
        max_concurrent_positions=2,
        max_aggregate_notional_pct=0.15,
    )


def test_valid_order_passes(engine):
    assert engine.validate_order("BTCUSDT", price=100.0, quantity=1.0, equity_baseline=BASELINE, leverage=LEVERAGE, min_notional=MIN_NOTIONAL) is True


def test_zero_or_negative_price_rejected(engine):
    with pytest.raises(RiskViolationError):
        engine.validate_order("BTCUSDT", price=0.0, quantity=1.0, equity_baseline=BASELINE, leverage=LEVERAGE, min_notional=MIN_NOTIONAL)


def test_notional_over_cap_rejected(engine):
    with pytest.raises(RiskViolationError):
        engine.validate_order("BTCUSDT", price=3000.0, quantity=1.0, equity_baseline=BASELINE, leverage=LEVERAGE, min_notional=MIN_NOTIONAL)  # notional 3000 > 2000 cap (10% of 20000)


def test_notional_below_exchange_minimum_rejected(engine):
    """
    Regression test: Binance Futures rejects any non-reduce-only order
    below its symbol's real minimum notional (error -4164, confirmed
    live) — previously this codebase only checked a maximum, so a
    strategy whose sizing isn't price-aware (e.g. EMACrossStrategy's
    hardcoded 0.01 units, ~$1 notional on SOLUSDT) would sail through our
    own risk check only to be silently rejected by the exchange itself.
    min_notional is passed per-call (not fixed at construction) since the
    real exchange minimum varies by symbol.
    """
    with pytest.raises(RiskViolationError):
        engine.validate_order("SOLUSDT", price=104.0, quantity=0.01, equity_baseline=BASELINE, leverage=LEVERAGE, min_notional=MIN_NOTIONAL)  # notional ~$1.04


def test_notional_at_exchange_minimum_passes(engine):
    assert engine.validate_order("BTCUSDT", price=50000.0, quantity=0.001, equity_baseline=BASELINE, leverage=LEVERAGE, min_notional=MIN_NOTIONAL) is True  # notional exactly 50


def test_notional_below_lower_symbol_minimum_passes(engine):
    """A symbol with a lower real exchange minimum (e.g. SOL/ADA's $5,
    vs BTC's $50) should allow a smaller order the flat old $50 constant
    used to block unnecessarily."""
    assert engine.validate_order("SOLUSDT", price=10.0, quantity=0.6, equity_baseline=BASELINE, leverage=LEVERAGE, min_notional=5.0) is True  # notional 6.0 >= 5.0


def test_concurrent_position_limit(engine):
    with pytest.raises(RiskViolationError):
        engine.validate_portfolio_exposure(open_position_count=2, current_aggregate_notional=0.0, new_order_notional=100.0, equity_baseline=BASELINE, leverage=LEVERAGE)


def test_aggregate_notional_limit(engine):
    with pytest.raises(RiskViolationError):
        engine.validate_portfolio_exposure(open_position_count=0, current_aggregate_notional=2900.0, new_order_notional=200.0, equity_baseline=BASELINE, leverage=LEVERAGE)  # 3100 > 3000 cap (15% of 20000)


def test_within_all_limits_passes(engine):
    assert engine.validate_portfolio_exposure(open_position_count=1, current_aggregate_notional=1000.0, new_order_notional=500.0, equity_baseline=BASELINE, leverage=LEVERAGE) is True


def test_aggregate_cap_scales_with_equity_baseline(engine):
    """
    The whole point of switching to percentages: the same 15% cap allows
    a larger aggregate notional against a bigger baseline, and a smaller
    one against a smaller baseline -- a fixed dollar cap couldn't do this.
    """
    assert engine.validate_portfolio_exposure(open_position_count=0, current_aggregate_notional=0.0, new_order_notional=5900.0, equity_baseline=40000.0, leverage=LEVERAGE) is True  # 5900 < 15% of 40000 (6000)
    with pytest.raises(RiskViolationError):
        engine.validate_portfolio_exposure(open_position_count=0, current_aggregate_notional=0.0, new_order_notional=1600.0, equity_baseline=10000.0, leverage=LEVERAGE)  # 1600 > 15% of 10000 (1500)


def test_leverage_scales_up_tradeable_capacity(engine):
    """
    Regression: with a small account and no leverage factored in, the
    per-order cap can fall below any realistic exchange minimum notional,
    permanently blocking every order regardless of size. Confirmed live:
    $30 equity * 10% = $3 max notional, already below the $5 minimum for
    SOL/ADA -- no notional value could ever satisfy both bounds at once.
    Leverage restores the account's actual tradeable capacity ($30 * 20x
    = $600 of real buying power). min_notional is set low here so this
    test isolates the leverage effect specifically, independent of the
    per-symbol minimum covered by other tests: the exact same $4 order is
    rejected at 1x leverage (exceeds the $3 cap) and passes at 20x
    leverage (comfortably under the new $60 cap).
    """
    small_equity = 30.0
    with pytest.raises(RiskViolationError):
        engine.validate_order("SOLUSDT", price=100.0, quantity=0.04, equity_baseline=small_equity, leverage=1.0, min_notional=1.0)  # notional 4.0 > 10% of (30*1)=3.0
    assert engine.validate_order("SOLUSDT", price=100.0, quantity=0.04, equity_baseline=small_equity, leverage=20.0, min_notional=1.0) is True  # same notional 4.0, now <= 10% of (30*20)=60.0


def test_drawdown_breach_raises(engine):
    with pytest.raises(RiskViolationError):
        engine.validate_account_drawdown(starting_balance=10000.0, current_equity=9000.0)  # 10% > 5% limit


def test_drawdown_within_limit_passes(engine):
    assert engine.validate_account_drawdown(starting_balance=10000.0, current_equity=9800.0) is True
