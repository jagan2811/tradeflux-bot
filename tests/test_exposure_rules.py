"""
Batch 20: the correlated-exposure rules (risk/exposure_rules.py) and how
the backtester applies them -- a cap on BTC-weighted exposure and a pause on
new longs after a sharp BTC drop. Both are off by default.
"""
import numpy as np
import pytest

from backtest.data import HOUR_MS, MINUTE_MS, ReferenceData, build_reference
from backtest.simulator import BacktestConfig, simulate
from risk.exposure_rules import (
    beta_weight,
    btc_move_blocks,
    btc_weighted_exposure,
    exposure_cap_allows,
    rolling_betas,
)
from tests.test_backtest import FLAT, T0, _grid, _signal_at


def _hourly_btc(hours, seed=0):
    rng = np.random.default_rng(seed)
    return 100.0 * np.exp(np.cumsum(rng.normal(0, 0.01, hours)))


# --- The rules ---------------------------------------------------------------------------

def test_rolling_beta_measures_how_much_a_coin_moves_with_btc():
    btc = _hourly_btc(200)
    log_btc = np.log(btc)
    closes = np.column_stack([np.exp(2 * log_btc), np.exp(0.5 * log_btc)])
    betas = rolling_betas(closes, btc, lookback=48)
    assert np.isnan(betas[10]).all()                     # under half the lookback
    assert betas[-1, 0] == pytest.approx(2.0) and betas[-1, 1] == pytest.approx(0.5)


def test_rolling_beta_has_no_look_ahead():
    btc = _hourly_btc(120)
    closes = np.column_stack([btc.copy()])
    before = rolling_betas(closes, btc, lookback=48)[80, 0]
    closes[90:, 0] *= np.linspace(1, 3, 30)              # change only the future
    assert rolling_betas(closes, btc, lookback=48)[80, 0] == pytest.approx(before)


def test_beta_weight_is_bounded_and_unknown_counts_as_one():
    assert beta_weight(1.4) == 1.4
    assert beta_weight(-0.3) == 0.0
    assert beta_weight(7.0) == 3.0
    assert beta_weight(float("nan")) == 1.0 and beta_weight(None) == 1.0


def test_exposure_cap():
    assert btc_weighted_exposure([(1, 1_000, 1.5), (1, 500, None), (-1, 400, 1.0)]) == pytest.approx(1_600)
    assert exposure_cap_allows(2_000, 1, 500, 1.0, equity=10_000, cap_pct=25)        # 2,500 <= 2,500
    assert not exposure_cap_allows(2_000, 1, 500, 1.2, equity=10_000, cap_pct=25)    # 2,600
    assert exposure_cap_allows(3_000, -1, 500, 1.0, equity=10_000, cap_pct=25)       # a short reduces it
    assert exposure_cap_allows(9e9, 1, 500, 1.0, equity=10_000, cap_pct=None)        # off


def test_btc_move_blocks_longs_on_a_drop_and_shorts_on_a_rise():
    assert btc_move_blocks(1, -2.5, 2.0) and not btc_move_blocks(-1, -2.5, 2.0)
    assert btc_move_blocks(-1, 2.0, 2.0) and not btc_move_blocks(1, 2.0, 2.0)
    assert not btc_move_blocks(1, -1.9, 2.0)
    assert not btc_move_blocks(1, -9.0, None) and not btc_move_blocks(1, None, 2.0)


# --- Reference data ------------------------------------------------------------------------

def test_hourly_closes_take_each_hours_last_candle():
    grid = _grid(np.full((6, 1), 1.0), symbols=["AUSDT"])
    start = T0 - 2 * HOUR_MS
    times = start + np.array([0, 30, 59, 60, 61, 125], dtype=np.int64) * MINUTE_MS
    k = {"open_time": times, "close": np.array([1.0, 2.0, 3.0, 4.0, 5.0, 6.0])}
    ref = build_reference({"AUSDT": k}, k, "AUSDT", grid, lookback_hours=2)
    assert ref.hour_close_times[0] == start + HOUR_MS - 1
    assert list(ref.hourly[:, 0]) == [3.0, 5.0, 6.0]      # 02:00 hour -> its 59th minute, etc.
    assert ref.close[5] == 6.0 and np.isnan(ref.close[:5]).all()     # BTC's minutes on the grid


# --- In the backtest -----------------------------------------------------------------------

def _with_reference(grid, coin_beta, btc_minutes=None, hours=100):
    """Attaches BTC with every coin moving `coin_beta` x BTC over the
    `hours` before the grid; BTC's minute closes default to flat."""
    btc = _hourly_btc(hours)
    hourly = np.column_stack([np.exp(coin_beta * np.log(btc))] * len(grid.symbols))
    close_times = T0 - (hours - np.arange(hours, dtype=np.int64)) * HOUR_MS - 1     # all closed before the grid
    minutes = np.full(len(grid.open_times), 100.0) if btc_minutes is None else np.asarray(btc_minutes, dtype=float)
    grid.reference = ReferenceData("BTCUSDT", minutes, close_times, hourly, btc)
    return grid


def _three_signals(n=6):
    grid = _grid(np.full((n, 3), 100.0), symbols=["AUSDT", "BUSDT", "CUSDT"])
    return grid, {s: _signal_at(n, [1]) for s in grid.symbols}


SIZED = dict(FLAT, sizing_mode="fixed_notional", sizing_value=1_000.0)


@pytest.mark.parametrize("beta,cap,entries", [(1.0, 25.0, 2), (2.0, 25.0, 1), (1.0, None, 3), (0.5, 16.0, 3)])
def test_the_cap_blocks_entries_past_the_btc_weighted_limit(beta, cap, entries):
    grid, sig = _three_signals()
    _with_reference(grid, beta)
    result = simulate(grid, BacktestConfig(**SIZED, max_btc_exposure_pct=cap, beta_lookback_hours=48), signals=sig)
    assert len(result.trades) == entries
    assert result.blocked_entries == ({"btc_exposure_cap": 3 - entries} if entries < 3 else {})


def test_a_btc_drop_pauses_new_longs():
    n = 6
    grid = _grid(np.full((n, 1), 100.0), symbols=["AUSDT"])
    _with_reference(grid, 1.0, btc_minutes=[100.0, 100.0, 97.5, 97.5, 97.5, 97.5])
    sig = {"AUSDT": _signal_at(n, [2])}
    paused = simulate(grid, BacktestConfig(**SIZED, btc_drop_pause_pct=2.0, btc_drop_window_minutes=2), signals=sig)
    assert paused.trades == [] and paused.blocked_entries == {"btc_drop_pause": 1}
    assert [e["kind"] for e in paused.events] == ["btc_drop_pause"]
    assert paused.events[0]["btc_move_pct"] == pytest.approx(-2.5)
    loose = simulate(grid, BacktestConfig(**SIZED, btc_drop_pause_pct=3.0, btc_drop_window_minutes=2), signals=sig)
    assert len(loose.trades) == 1


def test_the_rules_need_btc_and_are_off_by_default():
    grid, sig = _three_signals()
    with pytest.raises(ValueError, match="BTC"):
        simulate(grid, BacktestConfig(**SIZED, max_btc_exposure_pct=50.0), signals=sig)
    assert not BacktestConfig().needs_btc
    assert len(simulate(grid, BacktestConfig(**SIZED), signals=sig).trades) == 3


@pytest.mark.parametrize("change,message", [
    ({"max_btc_exposure_pct": 0}, "exposure cap"),
    ({"beta_lookback_hours": 5}, "lookback"),
    ({"btc_drop_pause_pct": -1}, "BTC drop"),
    ({"btc_drop_window_minutes": 0}, "window"),
])
def test_validation(change, message):
    assert any(message in p for p in BacktestConfig(**change).validate())
