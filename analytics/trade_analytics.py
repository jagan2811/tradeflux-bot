import math
import statistics
from datetime import datetime
from typing import Dict, List, Optional

# Return buckets for the distribution histogram, in % return on margin.
# The two open-ended edges catch anything beyond the fixed bands, so no
# trade is ever silently dropped from the chart.
RETURN_BUCKETS = [
    (None, -30.0, "< −30%"),
    (-30.0, -15.0, "−30 to −15%"),
    (-15.0, 0.0, "−15 to 0%"),
    (0.0, 15.0, "0 to 15%"),
    (15.0, 30.0, "15 to 30%"),
    (30.0, 60.0, "30 to 60%"),
    (60.0, 90.0, "60 to 90%"),
    (90.0, None, "90%+"),
]

# Hold-time bands in seconds, for "best/worst hold band" -- this fleet
# mostly holds minutes to hours, so the bands start fine-grained.
HOLD_BANDS = [
    (0, 15 * 60, "under 15m"),
    (15 * 60, 3600, "15m–1h"),
    (3600, 4 * 3600, "1–4h"),
    (4 * 3600, 24 * 3600, "4–24h"),
    (24 * 3600, 7 * 86400, "1–7d"),
    (7 * 86400, None, "7d+"),
]

WEEKDAYS = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]


def trade_return_pct(net_pnl: float, size: float, entry: float, leverage: float) -> Optional[float]:
    """Net P/L as a % of the margin the trade tied up (notional / leverage)."""
    margin = size * entry / (leverage or 1.0)
    if margin <= 0:
        return None
    return net_pnl / margin * 100.0


def _pearson(xs: List[float], ys: List[float]) -> Optional[float]:
    if len(xs) < 3:
        return None
    mx, my = statistics.fmean(xs), statistics.fmean(ys)
    sxx = sum((x - mx) ** 2 for x in xs)
    syy = sum((y - my) ** 2 for y in ys)
    if sxx == 0 or syy == 0:
        return None
    sxy = sum((x - mx) * (y - my) for x, y in zip(xs, ys))
    return sxy / math.sqrt(sxx * syy)


def _bucket_index(value: float, buckets) -> int:
    for i, (lo, hi, _) in enumerate(buckets):
        if (lo is None or value >= lo) and (hi is None or value < hi):
            return i
    return len(buckets) - 1


def compute_trade_analytics(trades: List[Dict], fill_times: List[datetime]) -> Dict:
    """
    Behavioural summary of closed trades plus a fill-time heatmap.

    `trades`: one dict per CLOSED position with symbol, net_pnl (realized
    P/L minus fees), size, entry, leverage, opened_at, closed_at.
    `fill_times`: every entry and exit fill timestamp (UTC, naive) in the
    selected period -- a position contributes one at open and one at close.

    Kept free of I/O so the numbers are unit-testable without a database.
    """
    enriched = []
    for t in trades:
        ret = trade_return_pct(t["net_pnl"], t["size"], t["entry"], t["leverage"])
        if ret is None or t["opened_at"] is None or t["closed_at"] is None:
            continue
        hold = max(0.0, (t["closed_at"] - t["opened_at"]).total_seconds())
        enriched.append({**t, "return_pct": ret, "hold_seconds": hold, "win": t["net_pnl"] > 0})

    wins = [t for t in enriched if t["win"]]
    losses = [t for t in enriched if not t["win"]]
    gross_profit = sum(t["net_pnl"] for t in wins)
    gross_loss = sum(t["net_pnl"] for t in losses)
    returns = [t["return_pct"] for t in enriched]

    summary = {
        "closed_trades": len(enriched),
        "wins": len(wins),
        "losses": len(losses),
        "win_rate": (len(wins) / len(enriched) * 100.0) if enriched else None,
        "gross_profit": gross_profit,
        "gross_loss": gross_loss,
        # None when there are no losing trades yet -- "infinite" isn't a
        # useful number to show, the dashboard says so in words instead.
        "profit_factor": (gross_profit / abs(gross_loss)) if gross_loss < 0 else None,
        "total_pnl": gross_profit + gross_loss,
        "expectancy": statistics.fmean([t["net_pnl"] for t in enriched]) if enriched else None,
        "avg_hold_seconds": statistics.fmean([t["hold_seconds"] for t in enriched]) if enriched else None,
        "avg_hold_winners_seconds": statistics.fmean([t["hold_seconds"] for t in wins]) if wins else None,
        "avg_hold_losers_seconds": statistics.fmean([t["hold_seconds"] for t in losses]) if losses else None,
    }

    counts = [0] * len(RETURN_BUCKETS)
    for r in returns:
        counts[_bucket_index(r, RETURN_BUCKETS)] += 1
    distribution = {
        "buckets": [
            {"label": label, "count": counts[i], "positive": lo is not None and lo >= 0}
            for i, (lo, _, label) in enumerate(RETURN_BUCKETS)
        ],
        "largest_win_pct": max((t["return_pct"] for t in wins), default=None),
        "largest_loss_pct": min((t["return_pct"] for t in losses), default=None),
        "median_pct": statistics.median(returns) if returns else None,
        "std_dev_pct": statistics.stdev(returns) if len(returns) >= 2 else None,
        "win_range_pct": [min(t["return_pct"] for t in wins), max(t["return_pct"] for t in wins)] if wins else None,
        "loss_range_pct": [min(t["return_pct"] for t in losses), max(t["return_pct"] for t in losses)] if losses else None,
    }

    grid = [[0] * 24 for _ in range(7)]
    for ts in fill_times:
        grid[ts.weekday()][ts.hour] += 1
    total_fills = len(fill_times)
    hour_totals = [sum(grid[d][h] for d in range(7)) for h in range(24)]
    day_totals = [sum(row) for row in grid]
    activity = {
        "grid": grid,
        "total_fills": total_fills,
        "busiest_hour": hour_totals.index(max(hour_totals)) if total_fills else None,
        "busiest_day": WEEKDAYS[day_totals.index(max(day_totals))] if total_fills else None,
        "busiest_day_fills": max(day_totals) if total_fills else 0,
        "weekend_share_pct": (day_totals[5] + day_totals[6]) / total_fills * 100.0 if total_fills else None,
        "overnight_share_pct": sum(hour_totals[0:6]) / total_fills * 100.0 if total_fills else None,
    }

    by_symbol: Dict[str, List[Dict]] = {}
    for t in enriched:
        by_symbol.setdefault(t["symbol"], []).append(t)
    pairs = []
    for symbol, rows in by_symbol.items():
        pairs.append({
            "symbol": symbol,
            "trades": len(rows),
            "win_rate": sum(1 for r in rows if r["win"]) / len(rows) * 100.0,
            "avg_return_pct": statistics.fmean([r["return_pct"] for r in rows]),
            "total_pnl": sum(r["net_pnl"] for r in rows),
        })
    pairs.sort(key=lambda p: p["total_pnl"], reverse=True)
    best = max(pairs, key=lambda p: p["avg_return_pct"]) if pairs else None
    worst = min(pairs, key=lambda p: p["avg_return_pct"]) if pairs else None
    pair_performance = {
        "pairs": pairs,
        "best": best,
        "worst": worst if worst is not best else None,
        "pairs_traded": len(pairs),
        "profitable_pairs": sum(1 for p in pairs if p["total_pnl"] > 0),
        "avg_return_pct": statistics.fmean(returns) if returns else None,
    }

    band_returns: Dict[int, List[float]] = {}
    for t in enriched:
        band_returns.setdefault(_bucket_index(t["hold_seconds"], HOLD_BANDS), []).append(t["return_pct"])
    band_avgs = [(HOLD_BANDS[i][2], statistics.fmean(v), len(v)) for i, v in sorted(band_returns.items())]
    correlation = _pearson([t["hold_seconds"] for t in enriched], returns)
    hold_vs_return = {
        "points": [
            {"symbol": t["symbol"], "hold_seconds": t["hold_seconds"], "return_pct": t["return_pct"], "win": t["win"]}
            for t in enriched
        ],
        "correlation": correlation,
        "best_band": ({"label": b[0], "avg_return_pct": b[1], "trades": b[2]} if (b := max(band_avgs, key=lambda x: x[1], default=None)) else None),
        "worst_band": ({"label": w[0], "avg_return_pct": w[1], "trades": w[2]} if (w := min(band_avgs, key=lambda x: x[1], default=None)) and len(band_avgs) > 1 else None),
    }

    return {
        "summary": summary,
        "distribution": distribution,
        "activity": activity,
        "pair_performance": pair_performance,
        "hold_vs_return": hold_vs_return,
    }
