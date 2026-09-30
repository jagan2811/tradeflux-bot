"""
BT1 of the Backtesting module: every strategy through its own code, strategy
timeframes, and the configurable controls -- sizing modes, take-profit and
stop modes, trailing stop, drawdown policy and basis, max daily loss, free
margin -- each checked against hand-computed numbers.
"""
import subprocess
import sys

import numpy as np
import pytest

from backtest.data import MINUTE_MS, build_grid, resample
from backtest.simulator import DAY_MS, BacktestConfig, simulate
from backtest.strategies import catalog, strategy_params_schema
from backtest.version import run_fingerprint, strategy_fingerprint
from tests.test_backtest import FIXTURE, FLAT, T0, _grid, _signal_at


def _one(closes, config, rows=(1,), highs=None, lows=None, **signal):
    grid = _grid(closes, highs=highs, lows=lows)
    return simulate(grid, config, signals={"C0USDT": _signal_at(len(closes), list(rows), **signal)})


# --- Sizing -----------------------------------------------------------------------------

@pytest.mark.parametrize("mode,value,extra,notional", [
    ("fixed_notional", 500.0, {}, 500.0),
    ("fixed_margin", 25.0, {}, 500.0),                                    # $25 x 20
    ("percent_equity", 2.0, {}, 4_000.0),                                 # 2% of $10,000 free x 20
    ("risk_per_trade", 1.0, {"stop_loss_mode": "fixed", "stop_loss_pct": 2.0}, 5_000.0),   # $100 / 2%
])
def test_sizing_modes(mode, value, extra, notional):
    result = _one([100.0] * 5, BacktestConfig(**FLAT, sizing_mode=mode, sizing_value=value, **extra))
    t = result.trades[0]
    assert t.qty * 100.0 == pytest.approx(notional)
    assert t.margin == pytest.approx(notional / 20)


def test_quantity_comes_from_the_signal_close_and_slippage_moves_the_fill():
    result = _one([100.0] * 5, BacktestConfig(**{**FLAT, "entry_slippage_pct": 0.5},
                                              sizing_mode="fixed_notional", sizing_value=500.0))
    t = result.trades[0]
    assert t.entry_price == pytest.approx(100.5) and t.qty == pytest.approx(5.0)


def test_percent_of_equity_uses_free_margin():
    grid = _grid(np.full((4, 2), 100.0), symbols=["AUSDT", "BUSDT"])
    sig = {s: _signal_at(4, [1]) for s in ("AUSDT", "BUSDT")}
    result = simulate(grid, BacktestConfig(**FLAT, sizing_mode="percent_equity", sizing_value=2.0), signals=sig)
    first, second = result.trades
    assert first.margin == pytest.approx(200.0)
    assert second.margin == pytest.approx((10_000 - 200) * 0.02)


def test_not_enough_free_margin_blocks_the_entry():
    grid = _grid(np.full((4, 2), 100.0), symbols=["AUSDT", "BUSDT"])
    sig = {s: _signal_at(4, [1]) for s in ("AUSDT", "BUSDT")}
    config = BacktestConfig(**FLAT, sizing_mode="fixed_margin", sizing_value=6_000.0,
                            max_notional_per_order_pct=100.0, max_aggregate_notional_pct=100.0)
    assert len(simulate(grid, config, signals=sig).trades) == 1


# --- Take-profit and stop ------------------------------------------------------------------

def test_take_profit_modes():
    closes = [100.0] * 8
    strategy = _one(closes, BacktestConfig(**FLAT)).trades[0]
    assert strategy.take_profit == pytest.approx(100.58)                          # the strategy's own level
    fixed = _one(closes, BacktestConfig(**FLAT, take_profit_mode="fixed", take_profit_pct=1.0)).trades[0]
    assert fixed.take_profit == pytest.approx(101.0)
    off = _one(closes, BacktestConfig(**FLAT, take_profit_mode="off", max_hold_minutes=3)).trades[0]
    assert off.take_profit is None and off.exit_reason == "max_hold"


def test_stop_from_the_strategy_is_re_anchored_on_the_fill():
    result = _one([100.0] * 5, BacktestConfig(**{**FLAT, "entry_slippage_pct": 1.0}, stop_loss_mode="strategy"), sl=2.0)
    t = result.trades[0]
    assert t.stop_loss == pytest.approx(101.0 * 0.98)


def test_a_stop_and_a_take_profit_in_one_candle_fill_the_stop():
    closes = [100.0, 100.0, 100.0, 100.0]
    result = _one(closes, BacktestConfig(**FLAT, stop_loss_mode="fixed", stop_loss_pct=1.0),
                  highs=[100, 100, 101, 100], lows=[100, 100, 98, 100])
    assert result.trades[0].exit_reason == "stop_loss" and result.trades[0].exit_price == pytest.approx(99.0)


def test_trailing_stop_ratchets_and_exits():
    closes = [100.0, 100.0, 100.0, 102.0, 103.0, 101.0, 101.0]
    config = BacktestConfig(**FLAT, stop_loss_mode="fixed", stop_loss_pct=5.0, trailing_stop=True,
                            trailing_activation_pct=1.0, trailing_distance_pct=1.0,
                            take_profit_mode="fixed", take_profit_pct=10.0)
    t = _one(closes, config).trades[0]
    assert t.exit_reason == "trailing_stop"
    assert t.exit_price == pytest.approx(103.0 * 0.99)                           # ratcheted on the 103 close


# --- Daily protection --------------------------------------------------------------------

def _crash_grid(n=1450, drop_to=93.0, coins=10):
    closes = np.full(n, 100.0)
    closes[5:] = drop_to
    return _grid(np.column_stack([closes] * coins), symbols=[f"C{j}USDT" for j in range(coins)])


def test_drawdown_hold_policy_keeps_positions_and_stops_new_entries_for_the_day():
    grid = _crash_grid()
    sig = {f"C{j}USDT": _signal_at(1450, [1, 8] if j == 0 else [1]) for j in range(10)}
    config = BacktestConfig(**FLAT, max_daily_drawdown_pct=0.05, max_concurrent_positions=10, drawdown_policy="hold")
    result = simulate(grid, config, signals=sig)
    assert {t.exit_reason for t in result.trades} == {"open"}
    assert result.events[0]["kind"] == "drawdown_limit" and result.events[0]["policy"] == "hold"
    assert len(result.trades) == 10, "no new entry after the limit"


def test_drawdown_from_the_days_peak():
    closes = [100.0, 100.0, 110.0, 110.0, 104.0, 104.0]
    rows = [1]
    start_basis = _one(closes, BacktestConfig(**FLAT, sizing_mode="fixed_notional", sizing_value=10_000.0,
                                              max_daily_drawdown_pct=0.05, take_profit_mode="fixed", take_profit_pct=50.0), rows)
    peak_basis = _one(closes, BacktestConfig(**FLAT, sizing_mode="fixed_notional", sizing_value=10_000.0,
                                             max_daily_drawdown_pct=0.05, drawdown_basis="day_peak",
                                             take_profit_mode="fixed", take_profit_pct=50.0), rows)
    assert start_basis.limit_days == []                                           # still up on the day
    assert peak_basis.limit_days == [T0] and peak_basis.trades[0].exit_reason == "drawdown"


def test_drawdown_protection_off_never_closes():
    result = simulate(_crash_grid(drop_to=80.0), BacktestConfig(**FLAT, daily_drawdown_enabled=False, max_concurrent_positions=10),
                      signals={f"C{j}USDT": _signal_at(1450, [1]) for j in range(10)})
    assert result.limit_days == [] and {t.exit_reason for t in result.trades} == {"open"}


def test_max_daily_loss_stops_entries_without_closing():
    grid = _crash_grid()
    sig = {f"C{j}USDT": _signal_at(1450, [1, 8] if j == 0 else [1]) for j in range(10)}
    config = BacktestConfig(**FLAT, daily_drawdown_enabled=False, max_daily_loss_usd=300.0, max_concurrent_positions=10)
    result = simulate(grid, config, signals=sig)
    assert [e["kind"] for e in result.events] == ["max_daily_loss"]
    assert {t.exit_reason for t in result.trades} == {"open"} and len(result.trades) == 10


# --- Timeframes ---------------------------------------------------------------------------

def test_resample_to_five_minutes():
    n = 12
    closes = np.arange(1.0, n + 1)
    grid = _grid(closes, highs=closes + 0.5, lows=closes - 0.5)
    grid.open, grid.volume = closes.reshape(-1, 1) - 0.1, np.ones((n, 1))
    bars = resample(grid, "5m")
    assert list(bars.rows) == [4, 9]                                             # :04 and :09 close each bar
    assert bars.open[0, 0] == pytest.approx(0.9) and bars.close[0, 0] == 5.0
    assert bars.high[1, 0] == 10.5 and bars.low[1, 0] == 5.5 and bars.volume[1, 0] == 5.0

    late = _grid(closes[2:])
    late.open_times = late.open_times + 2 * MINUTE_MS                           # starts at :02
    assert list(resample(late, "5m").rows) == [7], "the partial :00-:04 bucket is dropped; :05-:09 closes on row 7"


def test_signals_only_on_the_strategys_timeframe():
    grid = _grid([100.0] * 12)
    sig = _signal_at(12, [])
    sig.side[:], sig.confidence[:] = 1, 0.9                                        # a signal on every bar
    config = BacktestConfig(**FLAT, timeframe="5m", take_profit_mode="fixed", take_profit_pct=10.0)
    grid_bars = resample(grid, "5m")
    from backtest.goal_hunter_signals import Signals
    five = Signals(np.ones(len(grid_bars.rows), dtype=np.int8), np.full(len(grid_bars.rows), 0.9),
                   np.full(len(grid_bars.rows), 0.58), np.full(len(grid_bars.rows), 1.0))
    result = simulate(grid, config, signals={"C0USDT": five})
    assert result.trades[0].entry_time == int(grid.close_times[4])


# --- Strategies through their own code ----------------------------------------------------

def _fixture_grid():
    with np.load(FIXTURE) as f:
        c = {k: f[k] for k in f.files}
    k = {x: c[x] for x in ("open_time", "open", "high", "low", "close")}
    k["volume"] = np.ones(len(k["close"]))
    return build_grid({str(c["symbol"]): k}, int(k["open_time"][0]), int(k["open_time"][-1]) + MINUTE_MS), k


def test_goal_hunter_through_its_own_code_trades_like_the_fast_path():
    grid, _ = _fixture_grid()
    start = int(grid.close_times[150])
    fast = simulate(grid, BacktestConfig(**FLAT, allow_shorts=True), start_ms=start)
    code = simulate(grid, BacktestConfig(**FLAT, allow_shorts=True, use_strategy_code=True), start_ms=start)
    assert fast.trades, "the fixture should trade"
    assert [(t.entry_time, t.side, t.exit_reason) for t in code.trades] == \
           [(t.entry_time, t.side, t.exit_reason) for t in fast.trades]


def test_every_strategy_runs_through_its_own_code():
    grid, k = _fixture_grid()
    start = int(grid.close_times[150])
    for entry in catalog():
        params = {}
        if entry["id"] == "GRID_V1":
            params = {"grid_lower": float(k["low"].min()), "grid_upper": float(k["high"].max()), "grids": 10}
        config = BacktestConfig(**FLAT, strategy_id=entry["id"], strategy_params=params, min_confidence=0.0,
                                stop_loss_mode="strategy", use_strategy_code=True)
        simulate(grid, config, start_ms=start)                                    # raises on any failure


def test_grid_needs_its_levels():
    grid, _ = _fixture_grid()
    with pytest.raises(ValueError, match="grid_lower"):
        simulate(grid, BacktestConfig(**FLAT, strategy_id="GRID_V1"))


def test_catalog_and_parameters():
    entries = {e["id"]: e for e in catalog()}
    assert len(entries) == 14
    assert {i for i, e in entries.items() if e["fast_path"]} == {"GOAL_HUNTER_V1", "GOAL_HUNTER_TRAILING_V1"}
    trailing = {p["name"]: p["default"] for p in strategy_params_schema("GOAL_HUNTER_TRAILING_V1")}
    assert trailing["target_roi_pct"] == 100.0 and trailing["ema_period"] == 50, "inherits Goal Hunter's parameters"


# --- Run control, validation, provenance, isolation ---------------------------------------

def test_progress_and_cancel():
    calls = []
    grid = _grid([100.0] * 500)
    result = simulate(grid, BacktestConfig(**FLAT), signals={"C0USDT": _signal_at(500, [])},
                      progress=lambda done, total, trades: calls.append(done),
                      should_cancel=lambda: len(calls) >= 3)
    assert result.status == "cancelled" and 0 < len(result.times) < 500
    assert calls[0] == 0


def test_validation_explains_what_is_wrong():
    assert BacktestConfig().validate() == []
    problems = BacktestConfig(sizing_mode="risk_per_trade", sizing_value=1.0).validate()
    assert any("needs a stop-loss" in p for p in problems)
    assert any("would ever close" in p for p in BacktestConfig(take_profit_mode="off").validate())
    with pytest.raises(ValueError, match="Leverage"):
        simulate(_grid([100.0] * 3), BacktestConfig(leverage=500.0))


def test_runs_record_what_produced_them():
    fp = run_fingerprint("GOAL_HUNTER_V1", ["BTCUSDT"], "mainnet")
    assert set(fp) == {"engine_version", "git_commit", "git_dirty", "strategy_sha256", "data_sha256"}
    assert strategy_fingerprint("GOAL_HUNTER_V1") != strategy_fingerprint("GOAL_HUNTER_TRAILING_V1")


def test_the_backtester_never_loads_the_live_broker_or_engine():
    code = ("import sys, backtest.simulator, backtest.run, backtest.strategies, backtest.version, backtest.report, "
            "backtest.service, backtest.worker; "
            "bad = [m for m in sys.modules if m.startswith(('execution.brokers', 'apps.worker', 'execution.oms'))]; "
            "print(bad); sys.exit(1 if bad else 0)")
    done = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, cwd=str(FIXTURE.parents[2]))
    assert done.returncode == 0, done.stdout + done.stderr
