"""
Batch 21: limit (maker) entries and limit take-profits in the backtester.
A limit fills at its own price with the maker fee, only when a candle trades
through it; an unfilled entry expires, holds its slot meanwhile, and is
cancelled by drawdown protection. Market orders stay the default.
"""
import numpy as np
import pytest

from backtest.data import MINUTE_MS
from backtest.simulator import BacktestConfig, simulate
from tests.test_backtest import FLAT, T0, _grid, _signal_at

SIZED = dict(FLAT, sizing_mode="fixed_notional", sizing_value=1_000.0)
LIMIT = dict(SIZED, entry_order="limit", limit_timeout_minutes=3)


def _run(lows, config, highs=None, rows=(1,)):
    closes = [100.0] * len(lows)
    grid = _grid(closes, highs=highs or closes, lows=lows)
    return simulate(grid, config, signals={"C0USDT": _signal_at(len(lows), list(rows))})


def test_a_limit_entry_fills_at_its_price_with_the_maker_fee_when_traded_through():
    result = _run([100, 100, 100, 99.9, 100, 100, 100], BacktestConfig(**LIMIT))
    t = result.trades[0]
    assert t.entry_price == 100.0 and t.qty == pytest.approx(10.0)
    assert t.entry_time == T0 + 4 * MINUTE_MS - 1                 # the minute it filled
    assert t.entry_fee == pytest.approx(10 * 100.0 * 0.0002)
    assert t.take_profit == pytest.approx(100.58)                 # exits re-anchored on the limit price
    assert result.limit_orders == {"placed": 1, "filled": 1, "expired": 0, "cancelled": 0, "open_at_end": 0}


def test_touching_the_limit_is_not_a_fill_unless_asked():
    flat = [100.0] * 7
    result = _run(flat, BacktestConfig(**LIMIT))
    assert result.trades == [] and result.limit_orders["expired"] == 1
    touch = _run(flat, BacktestConfig(**LIMIT, limit_fill_on_touch=True))
    assert touch.trades[0].entry_time == T0 + 3 * MINUTE_MS - 1   # the next minute


def test_the_limit_offset_and_the_timeout():
    config = BacktestConfig(**LIMIT, limit_offset_pct=0.5)
    assert _run([100, 100, 99.6, 99.6, 99.6, 99.4, 100], config).trades == []    # 99.4 comes after 3 minutes
    t = _run([100, 100, 99.6, 99.4, 100, 100, 100], config).trades[0]
    assert t.entry_price == pytest.approx(99.5) and t.qty == pytest.approx(10.0)  # sized off the signal close


def test_a_resting_entry_holds_its_slot():
    n = 8
    grid = _grid(np.full((n, 2), 100.0), symbols=["AUSDT", "BUSDT"])
    sig = {"AUSDT": _signal_at(n, [1]), "BUSDT": _signal_at(n, [2, 6])}
    result = simulate(grid, BacktestConfig(**LIMIT, max_concurrent_positions=1, limit_fill_on_touch=True), signals=sig)
    assert [(t.symbol, t.entry_time) for t in result.trades] == [("AUSDT", T0 + 3 * MINUTE_MS - 1)]
    nothing_fills = simulate(grid, BacktestConfig(**LIMIT, max_concurrent_positions=1), signals=sig)
    # A's order expires at row 4; B's later signal (row 6) then gets the slot.
    assert nothing_fills.limit_orders["placed"] == 2


def test_drawdown_protection_cancels_resting_entries():
    n = 9
    closes = np.full((n, 2), 100.0)
    closes[4:, 0] = 50.0                                          # A halves after filling
    lows = closes.copy()
    lows[2, 0] = 99.9
    grid = _grid(closes, lows=lows, symbols=["AUSDT", "BUSDT"])
    sig = {"AUSDT": _signal_at(n, [1]), "BUSDT": _signal_at(n, [3])}
    config = BacktestConfig(**{**LIMIT, "sizing_value": 3_000.0, "limit_timeout_minutes": 5})
    result = simulate(grid, config, signals=sig)
    assert [t.symbol for t in result.trades] == ["AUSDT"] and result.trades[0].exit_reason == "drawdown"
    assert result.limit_orders["cancelled"] == 1


def test_a_limit_take_profit_fills_at_its_price_with_the_maker_fee():
    lows = [100.0] * 6
    touch = _run(lows, BacktestConfig(**SIZED, take_profit_order="limit"), highs=[100, 100, 100.58, 100, 100, 100])
    assert touch.trades[0].exit_reason == "open"
    through = _run(lows, BacktestConfig(**{**SIZED, "exit_slippage_pct": 0.14}, take_profit_order="limit"),
                   highs=[100, 100, 100.6, 100, 100, 100])
    t = through.trades[0]
    assert t.exit_reason == "take_profit" and t.exit_price == pytest.approx(100.58)   # no slippage
    assert t.exit_fee == pytest.approx(10 * 100.58 * 0.0002)
    market = _run(lows, BacktestConfig(**{**SIZED, "exit_slippage_pct": 0.14}), highs=[100, 100, 100.58, 100, 100, 100])
    assert market.trades[0].exit_price == pytest.approx(100.58 * (1 - 0.0014))


def test_market_orders_stay_the_default():
    config = BacktestConfig()
    assert config.entry_order == "market" and config.take_profit_order == "market"
    assert _run([100.0] * 4, BacktestConfig(**SIZED)).limit_orders == {}


@pytest.mark.parametrize("change,message", [
    ({"entry_order": "stop"}, "Order types"),
    ({"take_profit_order": "post"}, "Order types"),
    ({"limit_offset_pct": -1}, "offset"),
    ({"limit_timeout_minutes": 0}, "wait"),
    ({"maker_fee_pct": -1}, "Maker fee"),
])
def test_validation(change, message):
    assert any(message in p for p in BacktestConfig(**change).validate())
