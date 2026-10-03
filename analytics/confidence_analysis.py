"""
Confidence vs Outcome: do higher-confidence signals make better trades?
(CONFIDENCE_ANALYSIS_DESIGN.md.) Actual results only -- every signal
whose entry filled, joined to the position it opened.

Rules that keep the numbers honest:
  - an open trade is never a win or a loss. Closed-trade stats count closed
    trades only; "now" figures add open trades at the mark as if closed now
    (the same rule as the Strategy Scorecard -- with stop-loss off, losers
    stay open and closed-only stats flatter the strategy);
  - every rate carries its sample size and a 95% range, and a band with
    fewer closed trades than `min_n` is marked as not enough data;
  - time to outcome is Kaplan-Meier, open trades counted as "not yet",
    so slow trades that haven't finished don't vanish from the averages;
  - whether confidence predicts anything is a rank correlation with a
    range from resampling whole UTC days (100 correlated altcoins win and
    lose together, so trades aren't independent).

The aggregation over trades is free of I/O, so it's unit-testable without a
database; `load` does the queries.
"""
import math
import re
import statistics
from collections import defaultdict
from datetime import datetime
from typing import Dict, List, Optional, Sequence

import numpy as np
from sqlalchemy import text

from analytics.signal_analytics import SignalFilters
from analytics.strategy_scorecard import trade_result
from analytics.trade_size import ENTRY_QTY_JOIN, TRADE_SIZE

DEFAULT_EDGES = [50, 60, 70, 75, 80, 85, 90, 95, 100]
DEFAULT_THRESHOLDS = [70, 75, 80, 85, 90, 95]
DEFAULT_MIN_N = 30
WITHIN_MINUTES = [5, 10, 15, 30, 60]
_BOOTSTRAP_SAMPLES = 500
_MAX_CURVE_POINTS = 400


# ----------------------------------------------------------------------
# Small statistics, numpy only
# ----------------------------------------------------------------------
def wilson(wins: int, n: int, z: float = 1.96) -> Optional[List[float]]:
    """95% Wilson range for a win rate, in %: honest at small n and at 0%/100%,
    where the usual ±1.96·sd range collapses to nothing."""
    if n <= 0:
        return None
    p = wins / n
    denom = 1 + z * z / n
    centre = (p + z * z / (2 * n)) / denom
    half = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / denom
    return [max(0.0, centre - half) * 100.0, min(1.0, centre + half) * 100.0]


def _ranks(values: np.ndarray) -> np.ndarray:
    """Ranks with ties sharing their average rank."""
    _, inverse, counts = np.unique(values, return_inverse=True, return_counts=True)
    ends = np.cumsum(counts)
    return (ends - (counts + 1) / 2.0)[inverse]


def spearman(x: Sequence[float], y: Sequence[float]) -> Optional[float]:
    if len(x) < 3:
        return None
    rx, ry = _ranks(np.asarray(x, dtype=float)), _ranks(np.asarray(y, dtype=float))
    if rx.std() == 0 or ry.std() == 0:
        return None
    return float(np.corrcoef(rx, ry)[0, 1])


def spearman_by_day(points: List[Dict], seed: int = 0) -> Dict:
    """Rank correlation of confidence vs return, with a 95% range from
    resampling whole UTC days. Points: {"day", "confidence", "ret"}."""
    rho = spearman([p["confidence"] for p in points], [p["ret"] for p in points])
    by_day = defaultdict(list)
    for i, p in enumerate(points):
        by_day[p["day"]].append(i)
    ci = None
    if rho is not None and len(by_day) >= 2:
        conf = np.asarray([p["confidence"] for p in points], dtype=float)
        ret = np.asarray([p["ret"] for p in points], dtype=float)
        groups = [np.asarray(v) for v in by_day.values()]
        rng = np.random.default_rng(seed)
        samples = []
        for _ in range(_BOOTSTRAP_SAMPLES):
            idx = np.concatenate([groups[k] for k in rng.integers(0, len(groups), size=len(groups))])
            r = spearman(conf[idx], ret[idx])
            if r is not None:
                samples.append(r)
        if len(samples) >= _BOOTSTRAP_SAMPLES // 2:
            ci = [float(np.percentile(samples, 2.5)), float(np.percentile(samples, 97.5))]
    return {"rho": rho, "ci": ci, "n": len(points), "days": len(by_day)}


def kaplan_meier(durations: Sequence[float], closed: Sequence[bool]) -> List[List[float]]:
    """[[t, share still open after t]], open trades censored at their age."""
    pairs = sorted(zip(durations, closed))
    at_risk, survival, curve = len(pairs), 1.0, [[0.0, 1.0]]
    i = 0
    while i < len(pairs):
        t = pairs[i][0]
        events = censored = 0
        while i < len(pairs) and pairs[i][0] == t:
            events += pairs[i][1]
            censored += not pairs[i][1]
            i += 1
        if events and at_risk:
            survival *= 1 - events / at_risk
            curve.append([t, survival])
        at_risk -= events + censored
    return curve


def km_at(curve: List[List[float]], t: float) -> float:
    """Share of trades still open after t minutes."""
    s = 1.0
    for ti, si in curve:
        if ti > t:
            break
        s = si
    return s


def km_median(curve: List[List[float]]) -> Optional[float]:
    """Minutes by which half the trades had closed; None if not reached yet."""
    for t, s in curve:
        if s <= 0.5:
            return t
    return None


def max_drawdown(results_in_order: Sequence[float]) -> float:
    peak = equity = drawdown = 0.0
    for r in results_in_order:
        equity += r
        peak = max(peak, equity)
        drawdown = max(drawdown, peak - equity)
    return drawdown


# ----------------------------------------------------------------------
# Trades
# ----------------------------------------------------------------------
def exit_kind(leg: Optional[str], client_order_id: Optional[str]) -> str:
    """TP / SL / Manual / Other, from the closing order's leg (or, for
    orders older than the leg column, its NXS_EXIT_{id}_{LEG} id)."""
    raw = (leg or "").upper()
    if not raw and client_order_id and client_order_id.startswith("NXS_EXIT_"):
        raw = re.sub(r"_R\d+$", "", client_order_id).rsplit("_", 1)[-1].upper()
    if raw in ("TP", "TAKE_PROFIT"):
        return "TP"
    if raw in ("SL", "STOP_LOSS"):
        return "SL"
    if raw == "MANUAL":
        return "Manual"
    return "Other"


def prepare(rows: List[Dict], now: datetime) -> List[Dict]:
    """One dict per executed signal with its result, outcome and timing."""
    trades = []
    for r in rows:
        closed = r["status"] == "CLOSED"
        result = trade_result({
            "status": r["status"], "realized_pnl": r["realized_pnl"], "commission_paid": r["commission_paid"],
            "mark": r["mark"], "side": r["side"], "entry": r["entry"], "size": r["size"],
        })
        notional = (r["size"] or 0.0) * (r["entry"] or 0.0)
        end = r["closed_at"] if closed and r["closed_at"] else now
        minutes = max(0.0, (end - r["opened_at"]).total_seconds() / 60.0) if r["opened_at"] else None
        if closed:
            outcome = "win" if result > 0 else "loss" if result < 0 else "even"
        else:
            outcome = "open"
        trades.append({
            **r,
            "closed": closed,
            "result": result,
            "ret_pct": (result / notional * 100.0) if result is not None and notional > 0 else None,
            "outcome": outcome,
            "exit": exit_kind(r.get("exit_leg"), r.get("exit_client_order_id")) if closed else "Open",
            "minutes": minutes,
        })
    return trades


def _band_index(conf_pct: float, edges: Sequence[float]) -> int:
    """-1 below the first edge; the last band includes its upper edge."""
    if conf_pct < edges[0]:
        return -1
    for i in range(len(edges) - 1):
        if conf_pct < edges[i + 1]:
            return i
    return len(edges) - 2


def band_labels(edges: Sequence[float]) -> List[str]:
    return [f"{_fmt(edges[i])}–{_fmt(edges[i + 1]) if i == len(edges) - 2 else _fmt(edges[i + 1] - 1)}"
            for i in range(len(edges) - 1)]


def _fmt(v: float) -> str:
    return str(int(v)) if float(v).is_integer() else f"{v:g}"


def trade_stats(trades: List[Dict], min_n: int) -> Dict:
    """Everything the band and threshold tables show, for one group of trades."""
    closed = [t for t in trades if t["closed"]]
    open_ = [t for t in trades if not t["closed"]]
    wins = [t for t in closed if t["outcome"] == "win"]
    losses = [t for t in closed if t["outcome"] == "loss"]
    gross_win = sum(t["result"] for t in wins)
    gross_loss = -sum(t["result"] for t in losses)
    closed_net = sum(t["result"] for t in closed)
    open_priced = [t for t in open_ if t["result"] is not None]
    open_net = sum(t["result"] for t in open_priced)
    tp_minutes = [t["minutes"] for t in closed if t["exit"] == "TP" and t["minutes"] is not None]
    sl_minutes = [t["minutes"] for t in closed if t["exit"] == "SL" and t["minutes"] is not None]
    timed = [t for t in trades if t["minutes"] is not None]
    curve = kaplan_meier([t["minutes"] for t in timed], [t["closed"] for t in timed])
    by_close = sorted(closed, key=lambda t: t["closed_at"] or datetime.min)
    now_values = [t["result"] for t in closed] + [t["result"] for t in open_priced]
    return {
        "executed": len(trades),
        "closed": len(closed),
        "open": len(open_),
        "wins": len(wins),
        "losses": len(losses),
        "even": len(closed) - len(wins) - len(losses),
        "win_rate": (len(wins) / len(closed) * 100.0) if closed else None,
        "win_rate_ci": wilson(len(wins), len(closed)),
        "enough_data": len(closed) >= min_n,
        "avg_tp_minutes": statistics.fmean(tp_minutes) if tp_minutes else None,
        "avg_sl_minutes": statistics.fmean(sl_minutes) if sl_minutes else None,
        "median_minutes_km": km_median(curve),
        "avg_win": statistics.fmean([t["result"] for t in wins]) if wins else None,
        "avg_loss": statistics.fmean([t["result"] for t in losses]) if losses else None,
        "closed_net": closed_net,
        "open_net": open_net,
        "open_unpriced": len(open_) - len(open_priced),
        "net_now": closed_net + open_net,
        # None with no losses yet: "infinite" would read as a great result.
        "profit_factor": (gross_win / gross_loss) if gross_loss > 0 else None,
        "no_losses_yet": bool(closed) and gross_loss == 0,
        "max_drawdown": max_drawdown([t["result"] for t in by_close]),
        "expectancy_closed": (closed_net / len(closed)) if closed else None,
        "expectancy_now": statistics.fmean(now_values) if now_values else None,
        "exits": {k: sum(1 for t in closed if t["exit"] == k) for k in ("TP", "SL", "Manual", "Other")},
    }


def _cumulative_by_band(trades: List[Dict], edges: Sequence[float], labels: List[str]) -> List[Dict]:
    """Closed trades' cumulative net P&L per band over close time."""
    closed = sorted((t for t in trades if t["closed"] and t["closed_at"]), key=lambda t: t["closed_at"])
    running = {label: 0.0 for label in labels}
    points = []
    for t in closed:
        i = _band_index(t["confidence"], edges)
        if i < 0:
            continue
        running[labels[i]] += t["result"]
        points.append({"time": t["closed_at"].isoformat() + "Z", **{k: round(v, 4) for k, v in running.items()}})
    if len(points) > _MAX_CURVE_POINTS:
        step = len(points) / _MAX_CURVE_POINTS
        points = [points[int(i * step)] for i in range(_MAX_CURVE_POINTS - 1)] + [points[-1]]
    return points


def verdict(rel: Dict, min_n: int) -> Dict:
    """Plain-language reading of the rank correlation."""
    if rel["rho"] is None or rel["n"] < min_n:
        return {"key": "not_enough", "text": f"Not enough trades yet to tell ({rel['n']} with a result; {min_n} needed)."}
    if rel["ci"] is None or rel["days"] < 3:
        return {"key": "not_enough", "text": f"Trades span only {rel['days']} day(s); a few more days are needed for a reliable range."}
    lo, hi = rel["ci"]
    if lo > 0:
        return {"key": "positive", "text": "Higher confidence has gone with better results so far."}
    if hi < 0:
        return {"key": "negative", "text": "Higher confidence has gone with worse results so far."}
    return {"key": "none", "text": "No reliable relationship between confidence and results yet: the range includes zero."}


def analyse(
    trades: List[Dict], signal_bands: Dict[int, Dict], signal_thresholds: Dict[float, int], total_signals: int,
    edges: Sequence[float], thresholds: Sequence[float], min_n: int,
) -> Dict:
    labels = band_labels(edges)
    by_band: Dict[int, List[Dict]] = defaultdict(list)
    for t in trades:
        by_band[_band_index(t["confidence"], edges)].append(t)

    def band_row(i: int, label: str, lo: float, hi: float) -> Dict:
        s = signal_bands.get(i, {})
        return {"label": label, "min": lo, "max": hi, "signals": int(s.get("signals", 0)),
                "submitted": int(s.get("submitted", 0)), "skipped": int(s.get("skipped", 0)),
                "blocked": int(s.get("blocked", 0)), **trade_stats(by_band.get(i, []), min_n)}

    bands = [band_row(i, labels[i], edges[i], edges[i + 1]) for i in range(len(edges) - 1)]
    if signal_bands.get(-1, {}).get("signals") or by_band.get(-1):
        bands.insert(0, band_row(-1, f"under {_fmt(edges[0])}", 0, edges[0]))

    threshold_rows = []
    for level in thresholds:
        qualifying = int(signal_thresholds.get(level, 0))
        threshold_rows.append({
            "level": level, "signals": qualifying,
            "filtered_out_pct": ((1 - qualifying / total_signals) * 100.0) if total_signals else None,
            **trade_stats([t for t in trades if t["confidence"] >= level], min_n),
        })

    timed = [t for t in trades if t["minutes"] is not None]
    curve = kaplan_meier([t["minutes"] for t in timed], [t["closed"] for t in timed])
    closed_timed = sorted((t for t in timed if t["closed"]), key=lambda t: t["minutes"])
    pick = lambda t: t and {"symbol": t["symbol"], "minutes": t["minutes"], "confidence": t["confidence"], "exit": t["exit"]}

    points = [{"day": t["opened_at"].date(), "confidence": t["confidence"], "ret": t["ret_pct"]}
              for t in trades if t["ret_pct"] is not None and t["opened_at"]]
    rel = spearman_by_day(points)

    return {
        "summary": trade_stats(trades, min_n),
        "bands": bands,
        "thresholds": threshold_rows,
        "time_to_outcome": {
            "median_closed_minutes": statistics.median([t["minutes"] for t in closed_timed]) if closed_timed else None,
            "median_km_minutes": km_median(curve),
            "fastest": pick(closed_timed[0] if closed_timed else None),
            "slowest": pick(closed_timed[-1] if closed_timed else None),
            "within": [{"minutes": m, "closed_pct": (1 - km_at(curve, m)) * 100.0 if timed else None} for m in WITHIN_MINUTES],
            "curve": [[round(t, 2), round(s, 4)] for t, s in curve],
        },
        "relationship": {**rel, "verdict": verdict(rel, min_n)},
        "cumulative": {"labels": [b["label"] for b in bands if b["min"] >= edges[0]], "points": _cumulative_by_band(trades, edges, labels)},
    }


# ----------------------------------------------------------------------
# Queries
# ----------------------------------------------------------------------
def parse_levels(raw: Optional[str], default: Sequence[float], lo: float = 0.0, hi: float = 100.0) -> List[float]:
    """"50,60,70" -> sorted unique floats within [lo, hi]; default if unusable."""
    if not raw:
        return list(default)
    try:
        values = sorted({float(v) for v in raw.split(",") if v.strip()})
    except ValueError:
        return list(default)
    values = [v for v in values if lo <= v <= hi]
    return values or list(default)


async def load(session, f: SignalFilters, edges: Sequence[float], thresholds: Sequence[float], min_n: int, now: datetime) -> Dict:
    f.status = None
    cte, params = f.cte()
    # Edges and levels are floats parsed above, never user text, so they're
    # safe to inline; percent -> the 0-1 scale signals are stored in.
    band_case = " ".join(f"WHEN confidence < {edges[i + 1] / 100.0!r} THEN {i}" for i in range(len(edges) - 2))
    band_sql = f"CASE WHEN confidence < {edges[0] / 100.0!r} THEN -1 {band_case} ELSE {len(edges) - 2} END"
    band_rows = (await session.execute(text(cte + f"""
        SELECT {band_sql} AS b, COUNT(*) AS signals,
               COUNT(*) FILTER (WHERE decision = 'submitted') AS submitted,
               COUNT(*) FILTER (WHERE decision = 'skipped') AS skipped,
               COUNT(*) FILTER (WHERE decision = 'blocked') AS blocked
        FROM sig GROUP BY 1
    """), params)).mappings().fetchall()
    level_cols = ", ".join(f"COUNT(*) FILTER (WHERE confidence >= {lvl / 100.0!r}) AS l{i}" for i, lvl in enumerate(thresholds))
    totals = (await session.execute(text(cte + f"""
        SELECT COUNT(*) AS total, AVG(confidence) AS avg_conf,
               COUNT(DISTINCT strategy_id) AS strategies,
               COUNT(*) FILTER (WHERE decision = 'submitted' AND order_status IS NULL) AS lost_orders,
               COUNT(*) FILTER (WHERE status = 'executed') AS executed,
               AVG(confidence) FILTER (WHERE status = 'executed') AS avg_conf_executed,
               MIN(created_at) AS first_signal
               {', ' + level_cols if level_cols else ''}
        FROM sig
    """), params)).mappings().one()
    rows = (await session.execute(text(cte + f"""
        SELECT sig.id AS signal_id, sig.created_at, sig.symbol, sig.strategy_id, sig.confidence,
               p.id AS position_id, p.side::text AS side, {TRADE_SIZE} AS size, p.avg_entry_price AS entry,
               p.status::text AS status, p.realized_pnl, p.commission_paid, p.opened_at, p.closed_at,
               lp.price AS mark, x.leg AS exit_leg, x.client_order_id AS exit_client_order_id
        FROM sig
        JOIN positions p ON p.id = sig.trade_id
        LEFT JOIN live_prices lp ON lp.symbol = p.symbol
        {ENTRY_QTY_JOIN}
        LEFT JOIN LATERAL (
            SELECT o.leg, o.client_order_id FROM order_executions o
            WHERE o.position_id = p.id AND COALESCE(o.filled_quantity, 0) > 0
              AND (o.leg <> 'ENTRY' OR (o.leg IS NULL AND o.client_order_id LIKE 'NXS_EXIT_%'))
            ORDER BY o.updated_at DESC LIMIT 1
        ) x ON TRUE
        WHERE sig.status = 'executed'
    """), params)).mappings().fetchall()
    context = (await session.execute(text("""
        SELECT (SELECT value FROM system_settings WHERE key = 'min_signal_confidence') AS threshold,
               (SELECT MIN(opened_at) FROM positions) AS ledger_start,
               (SELECT COUNT(*) FROM bot_configs WHERE stop_loss_enabled IS FALSE) AS sl_off,
               (SELECT COUNT(*) FROM bot_configs) AS bots
    """))).mappings().one()

    trades = prepare([{
        "signal_id": r["signal_id"], "symbol": r["symbol"], "strategy_id": r["strategy_id"],
        # Rounded so 0.57 -> 57.0, not 56.999..., and bands agree with the SQL counts.
        "confidence": round(float(r["confidence"]) * 100.0, 6), "side": r["side"], "size": float(r["size"] or 0.0),
        "entry": float(r["entry"] or 0.0), "status": r["status"], "realized_pnl": float(r["realized_pnl"] or 0.0),
        "commission_paid": float(r["commission_paid"] or 0.0), "opened_at": r["opened_at"], "closed_at": r["closed_at"],
        "mark": float(r["mark"]) if r["mark"] is not None else None,
        "exit_leg": r["exit_leg"], "exit_client_order_id": r["exit_client_order_id"],
    } for r in rows], now)

    total = int(totals["total"] or 0)
    result = analyse(
        trades,
        {int(r["b"]): dict(r) for r in band_rows},
        {lvl: totals[f"l{i}"] for i, lvl in enumerate(thresholds)},
        total, edges, thresholds, min_n,
    )
    threshold = float(context["threshold"]) * 100.0 if context["threshold"] is not None else None
    result["summary"].update({
        "signals": total,
        "avg_confidence": float(totals["avg_conf"]) * 100.0 if totals["avg_conf"] is not None else None,
        "avg_confidence_executed": float(totals["avg_conf_executed"]) * 100.0 if totals["avg_conf_executed"] is not None else None,
    })
    result["context"] = {
        "current_threshold": threshold,
        "ledger_start": context["ledger_start"].isoformat() + "Z" if context["ledger_start"] else None,
        "first_signal": totals["first_signal"].isoformat() + "Z" if totals["first_signal"] else None,
        "strategies": int(totals["strategies"] or 0),
        "lost_orders": int(totals["lost_orders"] or 0),
        "stop_loss_off_bots": int(context["sl_off"] or 0),
        "bots": int(context["bots"] or 0),
        "edges": list(edges), "min_n": min_n,
        "simulated_available": False,
    }
    result["notes"] = _notes(result, threshold)
    return result


def _notes(result: Dict, threshold: Optional[float]) -> List[Dict]:
    """What the reader must know before trusting the numbers."""
    s, c, notes = result["summary"], result["context"], []
    if s["open"]:
        notes.append({"level": "warn", "text": (
            f"{s['open']} trade(s) still open ({_usd(s['open_net'])} at today's prices) aren't counted as wins or "
            f"losses. Win rates are closed trades only; \"now\" figures include open trades as if closed now.")})
    if c["stop_loss_off_bots"]:
        notes.append({"level": "warn", "text": (
            f"Stop-loss is off for {c['stop_loss_off_bots']} of {c['bots']} bots, so their trades can only close at "
            f"take-profit (or by hand). A high closed-trade win rate here mostly means the losers haven't closed.")})
    if threshold is not None:
        notes.append({"level": "info", "text": (
            f"Only signals at or above the {threshold:.0f}% threshold are traded, so lower bands have no actual "
            f"results. Simulated results for every signal come in a later stage.")})
    if c["lost_orders"]:
        notes.append({"level": "info", "text": (
            f"{c['lost_orders']} submitted signal(s) have no order record (cleared by an account reset), so their "
            f"outcome is unknown and they're left out.")})
    if c["strategies"] > 1:
        notes.append({"level": "info", "text": (
            "Several strategies are mixed: each scores confidence its own way, so pick one strategy for a fair comparison.")})
    if s["open_unpriced"]:
        notes.append({"level": "info", "text": f"{s['open_unpriced']} open trade(s) have no current price and are left out of \"now\" figures."})
    return notes


def _usd(v: float) -> str:
    return f"{'+' if v >= 0 else '−'}${abs(v):,.2f}"
