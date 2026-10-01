"""
What a backtest says: net result, expectancy with honest confidence ranges,
drawdowns, exits, how far trades went against their entry, per-period
results -- the same measures as the dashboard's Strategy Scorecard
(analytics/strategy_scorecard.py), so a backtest and live read alike.

Two confidence ranges for expectancy:
  - by trade: resamples trades independently -- too optimistic here, since
    100 correlated altcoins win and lose together;
  - by day: resamples whole UTC days with all their trades, which keeps
    that correlation. This is the one Phase 4's acceptance uses.
"""
import statistics
from collections import Counter, defaultdict
from datetime import datetime, timezone
from typing import Dict, List, Optional

import numpy as np

from analytics.strategy_scorecard import ADVERSE_BANDS, _band
from backtest.simulator import DAY_MS, BacktestResult, Trade

_BOOTSTRAP_SAMPLES = 2000


def _bootstrap_trades(values: np.ndarray, rng: np.random.Generator) -> Optional[List[float]]:
    if len(values) < 2:
        return None
    # In batches: a year's ~30,000 trades x 2,000 resamples at once is ~0.5 GB.
    batch = max(1, 2_000_000 // len(values))
    means = np.concatenate([
        rng.choice(values, size=(min(batch, _BOOTSTRAP_SAMPLES - i), len(values)), replace=True).mean(axis=1)
        for i in range(0, _BOOTSTRAP_SAMPLES, batch)
    ])
    return [float(np.percentile(means, 2.5)), float(np.percentile(means, 97.5))]


def _bootstrap_days(trades: List[Trade], rng: np.random.Generator) -> Optional[List[float]]:
    by_day: Dict[int, List[float]] = defaultdict(list)
    for t in trades:
        by_day[t.entry_time - t.entry_time % DAY_MS].append(t.pnl)
    if len(by_day) < 2:
        return None
    sums = np.array([sum(v) for v in by_day.values()])
    counts = np.array([len(v) for v in by_day.values()])
    picks = rng.integers(0, len(sums), size=(_BOOTSTRAP_SAMPLES, len(sums)))
    means = sums[picks].sum(axis=1) / counts[picks].sum(axis=1)
    return [float(np.percentile(means, 2.5)), float(np.percentile(means, 97.5))]


def _max_drawdown(equity: np.ndarray) -> Dict:
    if len(equity) == 0:
        return {"pct": 0.0, "usd": 0.0}
    peaks = np.maximum.accumulate(equity)
    dd = equity - peaks
    i = int(np.argmin(dd))
    return {"pct": float(dd[i] / peaks[i] * 100.0) if peaks[i] else 0.0, "usd": float(dd[i])}


def _daily_returns(result: BacktestResult) -> List[Dict]:
    days: Dict[int, List[float]] = {}
    start_equity = result.initial_equity
    out = []
    for t, e in zip(result.times, result.equity):
        day = int(t - t % DAY_MS)
        days.setdefault(day, []).append(e)
    for day, values in days.items():
        out.append({"day": day, "start": start_equity, "end": values[-1],
                    "pct": (values[-1] - start_equity) / start_equity * 100.0 if start_equity else 0.0})
        start_equity = values[-1]
    return out


def _drawdown_periods(times: np.ndarray, equity: np.ndarray) -> Dict:
    """Max drawdown's timing, how long it took to recover, and the average
    depth of every drawdown (each dip below a previous peak)."""
    if len(equity) == 0:
        return {"max_start": None, "max_bottom": None, "max_recovered": None,
                "max_duration_days": None, "recovery_days": None, "avg_pct": 0.0}
    peaks = np.maximum.accumulate(equity)
    dd = (equity - peaks) / np.where(peaks > 0, peaks, 1.0)
    bottom = int(np.argmin(dd))
    start = int(np.nonzero(equity[:bottom + 1] == peaks[bottom])[0][-1]) if bottom else 0
    later = np.nonzero(equity[bottom:] >= peaks[bottom])[0]
    recovered = bottom + int(later[0]) if len(later) else None
    # Average depth over separate drawdown episodes.
    depths, current = [], 0.0
    for v in dd:
        if v < 0:
            current = min(current, v)
        elif current < 0:
            depths.append(current)
            current = 0.0
    if current < 0:
        depths.append(current)
    day = 86_400_000
    return {
        "max_start": _iso(times[start]),
        "max_bottom": _iso(times[bottom]),
        "max_recovered": _iso(times[recovered]) if recovered is not None else None,
        "max_duration_days": float((times[recovered if recovered is not None else -1] - times[start]) / day),
        "recovery_days": float((times[recovered] - times[bottom]) / day) if recovered is not None else None,
        "avg_pct": float(np.mean(depths) * 100.0) if depths else 0.0,
    }


def _streaks(values: List[float]) -> Dict:
    best = worst = cur_w = cur_l = 0
    for v in values:
        if v > 0:
            cur_w, cur_l = cur_w + 1, 0
        else:
            cur_w, cur_l = 0, cur_l + 1
        best, worst = max(best, cur_w), max(worst, cur_l)
    return {"max_wins": best, "max_losses": worst}


def summarize(result: BacktestResult, seed: int = 0) -> Dict:
    rng = np.random.default_rng(seed)
    trades = [t for t in result.trades if not t.seeded]
    closed = [t for t in trades if t.exit_reason != "open"]
    still_open = [t for t in trades if t.exit_reason == "open"]
    pnls = np.array([t.pnl for t in trades])
    wins = [t for t in closed if t.pnl > 0]
    hits = [(t.exit_time - t.entry_time) / 60_000 for t in trades if t.exit_reason == "take_profit"]

    bands = [{"label": label, "closed": 0, "open": 0} for _, _, label in ADVERSE_BANDS]
    for t in trades:
        bands[_band(-t.adverse_pct)]["open" if t.exit_reason == "open" else "closed"] += 1

    daily = _daily_returns(result)
    final_equity = float(result.equity[-1]) if len(result.equity) else result.initial_equity
    losers = [t for t in closed if t.pnl <= 0]
    gross_win = sum(t.pnl for t in wins)
    gross_loss = sum(t.pnl for t in losers)
    days = len(result.times) / 1440 if len(result.times) else 0.0
    growth = final_equity / result.initial_equity if result.initial_equity else 0.0
    by_exit = sorted(closed, key=lambda t: t.exit_time)
    return {
        "initial_equity": result.initial_equity,
        "final_equity": final_equity,
        "status": result.status,
        # Compounded yearly rate; only meaningful over a month or more.
        "cagr_pct": (growth ** (365.0 / days) - 1) * 100.0 if days >= 30 and growth > 0 else None,
        "winning_trades": len(wins),
        "losing_trades": len(losers),
        "profit_factor": gross_win / abs(gross_loss) if gross_loss < 0 else None,
        "avg_win": gross_win / len(wins) if wins else None,
        "avg_loss": gross_loss / len(losers) if losers else None,
        "largest_win": max((t.pnl for t in closed), default=None),
        "largest_loss": min((t.pnl for t in closed), default=None),
        "avg_hold_minutes": float(np.mean([(t.exit_time - t.entry_time) / 60_000 for t in trades])) if trades else None,
        "streaks": _streaks([t.pnl for t in by_exit]),
        "drawdown": _drawdown_periods(result.times, result.equity),
        "risk_events": len(result.events),
        "entries_blocked": dict(result.blocked_entries),
        "limit_orders": dict(result.limit_orders),
        "period": {
            "start": _iso(result.times[0]) if len(result.times) else None,
            "end": _iso(result.times[-1]) if len(result.times) else None,
            "days": round(len(result.times) / 1440, 1),
            "coins": len(result.symbols),
        },
        # The whole account's change -- includes positions carried in from
        # live (validation) moving in price; the trade stats below don't.
        "net_total": final_equity - result.initial_equity,
        "carried_in": sum(1 for t in result.trades if t.seeded),
        "return_pct": (final_equity / result.initial_equity - 1) * 100.0,
        "closed_net": float(sum(t.pnl for t in closed)),
        "open_net": float(sum(t.pnl for t in still_open)),
        "fees": float(sum(t.entry_fee + t.exit_fee for t in trades)),
        "funding": float(sum(t.funding for t in trades)),
        "trades": len(trades),
        "closed_trades": len(closed),
        "open_at_end": len(still_open),
        "closed_win_rate": len(wins) / len(closed) * 100.0 if closed else None,
        "win_rate_all": float((pnls > 0).mean() * 100.0) if len(pnls) else None,
        "expectancy": float(pnls.mean()) if len(pnls) else None,
        "expectancy_ci_by_trade": _bootstrap_trades(pnls, rng),
        "expectancy_ci_by_day": _bootstrap_days(trades, rng),
        "exits": dict(Counter(t.exit_reason for t in trades)),
        "time_to_target_minutes": {
            "median": float(np.median(hits)) if hits else None,
            "p90": float(np.percentile(hits, 90)) if hits else None,
        },
        "adverse": {
            "bands": bands,
            "avg_pct": float(-np.mean([t.adverse_pct for t in trades])) if trades else None,
            "worst_pct": float(-min((t.adverse_pct for t in trades), default=0.0)),
        },
        "max_drawdown": _max_drawdown(result.equity),
        "worst_day_pct": min((d["pct"] for d in daily), default=None),
        "daily_limit_days": [_iso(d) for d in result.limit_days],
        "liquidations": [_iso(t) for t in result.liquidations],
        "open_positions": {
            "avg": float(result.open_positions.mean()) if len(result.open_positions) else 0.0,
            "max": int(result.open_positions.max()) if len(result.open_positions) else 0,
        },
    }


def per_period(result: BacktestResult, period: str = "month") -> List[Dict]:
    """Result per UTC day or calendar month: each period is judged on its
    own, the walk-forward view of a strategy whose rules don't change."""
    def key(ms: int) -> str:
        d = datetime.fromtimestamp(ms / 1000, tz=timezone.utc)
        return d.strftime("%Y-%m") if period == "month" else d.strftime("%Y-%m-%d")

    rows: Dict[str, Dict] = {}
    prev_equity = result.initial_equity
    for t, e in zip(result.times, result.equity):
        k = key(int(t))
        row = rows.setdefault(k, {"period": k, "start_equity": prev_equity, "peak": prev_equity, "max_dd_pct": 0.0,
                                  "entries": 0, "take_profits": 0})
        row["end_equity"] = e
        row["peak"] = max(row["peak"], e)
        row["max_dd_pct"] = min(row["max_dd_pct"], (e - row["peak"]) / row["peak"] * 100.0)
        prev_equity = e
    for tr in result.trades:
        if tr.seeded:
            continue
        k = key(tr.entry_time)
        if k in rows:
            rows[k]["entries"] += 1
        if tr.exit_reason == "take_profit" and key(tr.exit_time) in rows:
            rows[key(tr.exit_time)]["take_profits"] += 1
    out = []
    for row in rows.values():
        row["net"] = row["end_equity"] - row["start_equity"]
        row["return_pct"] = row["net"] / row["start_equity"] * 100.0 if row["start_equity"] else 0.0
        row.pop("peak")
        out.append(row)
    return out


def _iso(ms) -> str:
    return datetime.fromtimestamp(int(ms) / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M")


def format_summary(s: Dict) -> str:
    def usd(v):
        return "—" if v is None else f"{'+' if v >= 0 else '−'}${abs(v):,.2f}"

    def rng(r):
        return "—" if r is None else f"{usd(r[0])} to {usd(r[1])}"

    lines = [
        f"Period        {s['period']['start']} → {s['period']['end']} UTC ({s['period']['days']} days, {s['period']['coins']} coins)",
        f"Account       {usd(s['net_total'])} ({s['return_pct']:+.2f}%)"
        + (f" -- includes {s['carried_in']} positions carried in from live" if s['carried_in'] else ""),
        f"Trades' P&L   closed {usd(s['closed_net'])} · open at end {usd(s['open_net'])}",
        f"Costs         fees {usd(-s['fees'])} · funding {usd(s['funding'])}",
        f"Trades        {s['trades']} ({s['closed_trades']} closed, {s['open_at_end']} open at end) · exits {s['exits']}",
        f"Win rate      {s['win_rate_all']:.1f}% all trades · {s['closed_win_rate']:.1f}% closed only" if s['win_rate_all'] is not None and s['closed_win_rate'] is not None else "Win rate      —",
        f"Expectancy    {usd(s['expectancy'])} / trade · 95% range by day {rng(s['expectancy_ci_by_day'])} · by trade {rng(s['expectancy_ci_by_trade'])}",
        f"Time to TP    median {s['time_to_target_minutes']['median'] or 0:.0f} min · 9 in 10 within {s['time_to_target_minutes']['p90'] or 0:.0f} min",
        f"Against you   avg {s['adverse']['avg_pct'] or 0:.2f}% · worst {s['adverse']['worst_pct']:.2f}% · "
        + " | ".join(f"{b['label']}: {b['closed']}+{b['open']}" for b in s['adverse']['bands']),
        f"Drawdown      max {s['max_drawdown']['pct']:.2f}% ({usd(s['max_drawdown']['usd'])}) · worst day {s['worst_day_pct']:+.2f}%" if s['worst_day_pct'] is not None else "Drawdown      —",
        f"Limits        drawdown protection triggered {len(s['daily_limit_days'])}x · liquidations {len(s['liquidations'])} · positions avg {s['open_positions']['avg']:.1f}, max {s['open_positions']['max']}",
    ]
    return "\n".join(lines)
