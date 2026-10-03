"""
Batch 18 of the Phase 4 plan: the offline backtester. The fast signal path
must agree with the real GoalHunterStrategy, and the simulator must apply
live's exits, gates, costs and limits exactly.
"""
import io
import zipfile
from pathlib import Path

import numpy as np
import pytest

import backtest.data as data
from backtest.data import MINUTE_MS, MinuteGrid, build_grid
from backtest.goal_hunter_signals import Signals, compute_signals, parity_check
from backtest.report import per_period, summarize
from backtest.simulator import DAY_MS, BacktestConfig, Trade, simulate

T0 = 1_790_000_000_000 - 1_790_000_000_000 % DAY_MS      # a UTC midnight


def _grid(closes, highs=None, lows=None, funding=None, symbols=None):
    closes = np.atleast_2d(np.asarray(closes, dtype=float))
    if closes.shape[0] == 1 and symbols is None:
        closes = closes.T
    n, s = closes.shape
    highs = closes if highs is None else np.atleast_2d(np.asarray(highs, dtype=float)).reshape(n, s)
    lows = closes if lows is None else np.atleast_2d(np.asarray(lows, dtype=float)).reshape(n, s)
    return MinuteGrid(symbols or [f"C{j}USDT" for j in range(s)], T0 + np.arange(n, dtype=np.int64) * MINUTE_MS,
                      closes.copy(), highs, lows, closes, funding or {})


def _signal_at(n, rows, side=1, conf=0.9, tp=0.58, sl=1.0):
    # Live only uses a strategy's exit levels when it gives both (see
    # risk/position_rules.compute_exit_levels), as Goal Hunter does.
    s = Signals(np.zeros(n, dtype=np.int8), np.zeros(n), np.full(n, tp), np.full(n, sl))
    for r in rows:
        s.side[r], s.confidence[r] = side, conf
    return s


FLAT = dict(entry_slippage_pct=0.0, exit_slippage_pct=0.0, close_all_slippage_pct=0.0, initial_equity=10_000.0)


# --- Signals --------------------------------------------------------------------------

FIXTURE = Path(__file__).parent / "fixtures" / "goal_hunter_candles.npz"


def test_the_fast_signals_match_the_real_strategy():
    # 900 real minutes of TRXUSDT on the demo exchange (29 Sep 2026), a
    # stretch where Goal Hunter signals often.
    with np.load(FIXTURE) as f:
        c = {k: f[k] for k in f.files}
    times = c["open_time"] + MINUTE_MS - 1
    result = parity_check(c["open"], c["high"], c["low"], c["close"], times, str(c["symbol"]))
    assert result["live_signals"] > 100, "the fixture should make the strategy signal"
    assert result["agreement"] >= 0.99


def test_missing_candles_never_signal_and_are_skipped_by_the_indicators():
    n = 400
    close = 100 + np.arange(n) * 0.01
    with_gap = close.copy()
    with_gap[200] = np.nan
    s = compute_signals(with_gap, with_gap, with_gap)
    assert s.side[200] == 0
    compact = compute_signals(np.delete(close, 200), np.delete(close, 200), np.delete(close, 200))
    assert (s.side[201:] == compact.side[200:]).all()


# --- Exits, costs ----------------------------------------------------------------------

def test_a_take_profit_fills_at_its_trigger_less_slippage_with_fees():
    closes = [100.0] * 5 + [100.2, 100.7, 100.7]
    grid = _grid(closes, highs=[c + 0.05 for c in closes])
    config = BacktestConfig(**{**FLAT, "exit_slippage_pct": 0.1})
    result = simulate(grid, config, signals={"C0USDT": _signal_at(8, [2])})
    trade = result.trades[0]
    notional = 10_000 * 0.05 / 50 * 20                          # dynamic sizing: $200
    assert trade.qty * trade.entry_price == pytest.approx(notional)
    assert trade.take_profit == pytest.approx(100.58)
    assert trade.exit_reason == "take_profit" and trade.exit_price == pytest.approx(100.58 * 0.999)
    gross = trade.qty * (100.58 * 0.999 - 100.0)
    fees = notional * 0.0004 + trade.qty * trade.exit_price * 0.0004
    assert trade.pnl == pytest.approx(gross - fees)
    assert result.equity[-1] == pytest.approx(10_000 + trade.pnl)


def test_without_a_stop_a_losing_position_stays_open_and_is_marked_at_the_end():
    closes = [100.0, 100.0, 100.0, 97.0, 95.0, 96.0]
    grid = _grid(closes, lows=[c - 0.5 for c in closes])
    result = simulate(grid, BacktestConfig(**FLAT), signals={"C0USDT": _signal_at(6, [1])})
    trade = result.trades[0]
    assert trade.exit_reason == "open" and trade.exit_price == 96.0
    assert trade.adverse_pct == pytest.approx(-5.5)             # low 94.5 vs entry 100
    s = summarize(result)
    assert s["open_at_end"] == 1 and s["open_net"] == pytest.approx(trade.pnl)


def test_optional_stop_loss_and_max_hold():
    closes = [100.0, 100.0, 99.0, 98.0, 98.0, 98.0]
    grid = _grid(closes)
    stopped = simulate(grid, BacktestConfig(**FLAT, stop_loss_mode="fixed", stop_loss_pct=1.5), signals={"C0USDT": _signal_at(6, [1])})
    assert stopped.trades[0].exit_reason == "stop_loss" and stopped.trades[0].exit_price == pytest.approx(98.5)
    timed = simulate(grid, BacktestConfig(**FLAT, max_hold_minutes=2), signals={"C0USDT": _signal_at(6, [1])})
    assert timed.trades[0].exit_reason == "max_hold" and timed.trades[0].exit_time == int(grid.close_times[3])


def test_a_long_pays_positive_funding():
    closes = [100.0] * 6
    funding = {"C0USDT": (np.array([T0 + 3 * MINUTE_MS + 1]), np.array([0.0001]))}
    result = simulate(_grid(closes, funding=funding), BacktestConfig(**FLAT), signals={"C0USDT": _signal_at(6, [1])})
    assert result.trades[0].funding == pytest.approx(-200 * 0.0001)


# --- Gates and limits ------------------------------------------------------------------

def test_entries_respect_the_concurrent_and_aggregate_caps():
    n, coins = 5, 6
    grid = _grid(np.full((n, coins), 50.0), symbols=[f"C{j}USDT" for j in range(coins)])
    sig = {f"C{j}USDT": _signal_at(n, [1]) for j in range(coins)}
    capped = simulate(grid, BacktestConfig(**FLAT, max_concurrent_positions=4), signals=sig)
    assert len(capped.trades) == 4
    # Aggregate cap at a 20x reference: 5% x 20 = 100% of equity; each entry is 1/3 of it here.
    tight = simulate(grid, BacktestConfig(**FLAT, max_concurrent_positions=3), signals=sig)
    assert len(tight.trades) == 3
    fat = BacktestConfig(**FLAT, sizing_mode="fixed_notional", sizing_value=4_000.0, reference_leverage=20)
    assert len(simulate(grid, fat, signals=sig).trades) == 2


def test_low_confidence_and_shorts_are_skipped():
    grid = _grid([100.0] * 5, symbols=None)
    assert simulate(grid, BacktestConfig(**FLAT), signals={"C0USDT": _signal_at(5, [1], conf=0.79)}).trades == []
    assert simulate(grid, BacktestConfig(**FLAT), signals={"C0USDT": _signal_at(5, [1], side=-1)}).trades == []
    assert len(simulate(grid, BacktestConfig(**FLAT, allow_shorts=True),
                        signals={"C0USDT": _signal_at(5, [1], side=-1)}).trades) == 1


def test_the_daily_loss_limit_closes_everything_and_waits_for_the_next_day():
    n = 1440 + 10
    closes = np.full(n, 100.0)
    closes[5:] = 93.0                  # every coin down 7%: 10 x $1,000 positions lose $700, 7% of equity
    grid = _grid(np.column_stack([closes] * 10), symbols=[f"C{j}USDT" for j in range(10)])
    rows = [1, 1440 + 2]
    sig = {f"C{j}USDT": _signal_at(n, rows) for j in range(10)}
    config = BacktestConfig(**FLAT, max_daily_drawdown_pct=0.05, max_concurrent_positions=10)
    result = simulate(grid, config, signals=sig)
    first_day = [t for t in result.trades if t.entry_time < T0 + DAY_MS]
    assert {t.exit_reason for t in first_day} == {"drawdown"}
    assert result.limit_days == [T0]
    assert all(t.entry_time >= T0 + DAY_MS for t in result.trades if t not in first_day), "no entries the rest of the day"
    assert any(t.entry_time >= T0 + DAY_MS for t in result.trades), "entries resume the next UTC day"


def test_no_entries_while_the_engine_was_down_but_take_profits_still_fill():
    closes = [100.0, 100.0, 100.0, 101.0, 101.0, 101.0]
    grid = _grid(closes)
    seeded = Trade(symbol="C0USDT", side=1, entry_time=T0 - MINUTE_MS, entry_price=100.0, qty=2.0,
                   take_profit=100.58, stop_loss=None, entry_fee=0.08, seeded=True)
    down = [(T0, T0 + 10 * MINUTE_MS)]
    result = simulate(grid, BacktestConfig(**FLAT), signals={"C0USDT": _signal_at(6, [4])},
                      entries_blocked_windows=down, initial_positions=[seeded])
    assert seeded.exit_reason == "take_profit"
    assert [t for t in result.trades if not t.seeded] == []


def test_liquidation_closes_everything():
    closes = [100.0, 100.0, 100.0, 1.0, 1.0]
    grid = _grid(closes)
    config = BacktestConfig(**{**FLAT, "initial_equity": 10.0}, sizing_mode="fixed_notional", sizing_value=1_000.0,
                            leverage=125.0,
                            max_notional_per_order_pct=100.0, max_aggregate_notional_pct=100.0,
                            daily_drawdown_enabled=False)
    result = simulate(grid, config, signals={"C0USDT": _signal_at(5, [1])})
    assert result.trades[0].exit_reason == "liquidation" and result.liquidations


# --- Report ---------------------------------------------------------------------------

def test_report_totals_and_periods():
    closes = [100.0] * 3 + [100.6] * 3
    grid = _grid(closes, highs=[c + 0.1 for c in closes])
    result = simulate(grid, BacktestConfig(**FLAT), signals={"C0USDT": _signal_at(6, [1])})
    s = summarize(result)
    assert s["trades"] == 1 and s["exits"] == {"take_profit": 1}
    assert s["net_total"] == pytest.approx(result.trades[0].pnl)
    assert s["time_to_target_minutes"]["median"] == pytest.approx(2.0)
    rows = per_period(result, "day")
    assert sum(r["net"] for r in rows) == pytest.approx(s["net_total"])


# --- Data -----------------------------------------------------------------------------

def test_build_grid_aligns_minutes_and_leaves_gaps_empty():
    k = {"open_time": np.array([T0, T0 + 2 * MINUTE_MS]), "open": np.array([1.0, 3.0]),
         "high": np.array([1.0, 3.0]), "low": np.array([1.0, 3.0]), "close": np.array([1.0, 3.0])}
    grid = build_grid({"AUSDT": k}, T0, T0 + 3 * MINUTE_MS)
    assert grid.close[:, 0][0] == 1.0 and np.isnan(grid.close[1, 0]) and grid.close[2, 0] == 3.0


def test_vision_files_import_with_or_without_a_header(tmp_path, monkeypatch):
    monkeypatch.setattr(data, "DATA_DIR", tmp_path)
    root = tmp_path / "vision"
    folder = root / "klines" / "AUSDT"
    folder.mkdir(parents=True)
    rows = [f"{T0 + i * MINUTE_MS},1,2,0.5,1.5,10,{T0 + i * MINUTE_MS + 59999},0,0,0,0,0" for i in range(3)]
    for name, header in (("AUSDT-1m-2026-08.zip", True), ("AUSDT-1m-2026-09.zip", False)):
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w") as z:
            body = ("open_time,open,high,low,close,volume,close_time,a,b,c,d,e\n" if header else "") + "\n".join(rows)
            z.writestr(name.replace(".zip", ".csv"), body)
        (folder / name).write_bytes(buf.getvalue())
    assert data.import_vision_klines("AUSDT", root=root) == 6
    cached = data.load_cached_klines("mainnet", "AUSDT")
    assert list(cached["open_time"]) == [T0, T0 + MINUTE_MS, T0 + 2 * MINUTE_MS], "duplicates merged"
