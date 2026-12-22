import pytest

from core.exceptions import RiskViolationError
from risk.limits import RiskEngine

# The fixture's reference leverage is 1x so pct * baseline reproduces the
# exact dollar thresholds these assertions were written against (10% of
# 20000 = 2000 per-order cap, 15% of 20000 = 3000 aggregate cap). The
# reference leverage itself is covered by the tests at the bottom.
BASELINE = 20000.0
MIN_NOTIONAL = 50.0  # exchange minimum for the test's symbol, per-call now


@pytest.fixture
def engine():
    return RiskEngine(
        max_notional_per_order_pct=0.10,
        max_daily_drawdown_pct=0.05,
        max_concurrent_positions=2,
        max_aggregate_notional_pct=0.15,
        reference_leverage=1.0,
    )


def test_valid_order_passes(engine):
    assert engine.validate_order("BTCUSDT", price=100.0, quantity=1.0, equity_baseline=BASELINE, min_notional=MIN_NOTIONAL) is True


def test_zero_or_negative_price_rejected(engine):
    with pytest.raises(RiskViolationError):
        engine.validate_order("BTCUSDT", price=0.0, quantity=1.0, equity_baseline=BASELINE, min_notional=MIN_NOTIONAL)


def test_notional_over_cap_rejected(engine):
    with pytest.raises(RiskViolationError):
        engine.validate_order("BTCUSDT", price=3000.0, quantity=1.0, equity_baseline=BASELINE, min_notional=MIN_NOTIONAL)  # notional 3000 > 2000 cap (10% of 20000)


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
        engine.validate_order("SOLUSDT", price=104.0, quantity=0.01, equity_baseline=BASELINE, min_notional=MIN_NOTIONAL)  # notional ~$1.04


def test_notional_at_exchange_minimum_passes(engine):
    assert engine.validate_order("BTCUSDT", price=50000.0, quantity=0.001, equity_baseline=BASELINE, min_notional=MIN_NOTIONAL) is True  # notional exactly 50


def test_notional_below_lower_symbol_minimum_passes(engine):
    """A symbol with a lower real exchange minimum (e.g. SOL/ADA's $5,
    vs BTC's $50) should allow a smaller order the flat old $50 constant
    used to block unnecessarily."""
    assert engine.validate_order("SOLUSDT", price=10.0, quantity=0.6, equity_baseline=BASELINE, min_notional=5.0) is True  # notional 6.0 >= 5.0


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


def test_caps_scale_by_the_fixed_reference_leverage():
    """
    A small leveraged account must still be able to trade: at 1x, $30
    equity x 10% = $3 -- below any exchange minimum (confirmed live). The
    per-order cap uses its fixed reference leverage (20x) by
    default: $30 x 20 x 10% = $60, so a $4 order passes.
    """
    at_one_x = RiskEngine(max_notional_per_order_pct=0.10, reference_leverage=1.0)
    default = RiskEngine(max_notional_per_order_pct=0.10)
    with pytest.raises(RiskViolationError):
        at_one_x.validate_order("SOLUSDT", price=100.0, quantity=0.04, equity_baseline=30.0, min_notional=1.0)
    assert default.reference_leverage == 50
    assert default.per_order_reference_leverage == 20
    assert default.validate_order("SOLUSDT", price=100.0, quantity=0.04, equity_baseline=30.0, min_notional=1.0) is True


def test_live_caps():
    """5% x 20 = one order up to 100% of equity (unchanged by the 50x
    leverage ceiling); 4% x 50 = all positions together up to 200%."""
    live = RiskEngine(max_notional_per_order_pct=0.05, max_aggregate_notional_pct=0.04, max_concurrent_positions=50)
    assert live.validate_order("BTCUSDT", price=1.0, quantity=10_000.0, equity_baseline=10_000.0, min_notional=5) is True
    with pytest.raises(RiskViolationError, match="100% of"):
        live.validate_order("BTCUSDT", price=1.0, quantity=10_001.0, equity_baseline=10_000.0, min_notional=5)
    assert live.validate_portfolio_exposure(0, 19_000.0, 1_000.0, equity_baseline=10_000.0) is True
    with pytest.raises(RiskViolationError, match="200% of"):
        live.validate_portfolio_exposure(0, 19_000.0, 1_001.0, equity_baseline=10_000.0)


def test_fifty_trades_at_50x_fit_a_2_percent_margin_budget():
    """$700 x 2% / 50 = $0.28 margin x 50 = $14 a trade: all 50 fit, no more."""
    live = RiskEngine(max_notional_per_order_pct=0.05, max_aggregate_notional_pct=0.02, max_concurrent_positions=50)
    assert live.validate_order("SOLUSDT", price=1.0, quantity=14.0, equity_baseline=700.0, min_notional=5) is True
    assert live.validate_portfolio_exposure(49, 49 * 14.0, 14.0, equity_baseline=700.0) is True
    with pytest.raises(RiskViolationError):
        live.validate_portfolio_exposure(49, 49 * 14.0, 15.0, equity_baseline=700.0)


def test_drawdown_breach_raises(engine):
    with pytest.raises(RiskViolationError):
        engine.validate_account_drawdown(starting_balance=10000.0, current_equity=9000.0)  # 10% > 5% limit


def test_drawdown_within_limit_passes(engine):
    assert engine.validate_account_drawdown(starting_balance=10000.0, current_equity=9800.0) is True
