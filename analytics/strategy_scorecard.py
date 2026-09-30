"""
Strategy scorecard: what each strategy has really made, with open positions
counted at today's price.

Closed-trade stats alone flatter a take-profit-only strategy: winners close
at the target and join the record, losers stay open and never do (live on
30 Sep 2026: a 96% win rate on closed trades, while the open ones were down
almost as much as the closed ones had made). Everything here counts every
trade -- closed at its booked result, open at the mark price as if closed
now -- plus funding.

Kept free of I/O so the numbers are unit-testable without a database.
"""
import math
import statistics
from datetime import datetime
from typing import Dict, List, Optional, Sequence

# How far a trade went against its entry before it closed (or so far, if
# open), in % of price. At 20x leverage 5% of price is the whole margin.
ADVERSE_BANDS = [
    (0.0, 1.0, "under 1%"),
    (1.0, 2.0, "1–2%"),
    (2.0, 3.0, "2–3%"),
    (3.0, 5.0, "3–5%"),
    (5.0, None, "5% or more"),
]

LONG_HOLD_SECONDS = 24 * 3600


def _band(depth_pct: float) -> int:
    for i, (lo, hi, _) in enumerate(ADVERSE_BANDS):
        if depth_pct >= lo and (hi is None or depth_pct < hi):
            return i
    return len(ADVERSE_BANDS) - 1


def _percentile(values: Sequence[float], q: float) -> Optional[float]:
    if not values:
        return None
    ordered = sorted(values)
    k = (len(ordered) - 1) * q
    lo, hi = math.floor(k), math.ceil(k)
    return ordered[lo] + (ordered[hi] - ordered[lo]) * (k - lo)


def trade_result(p: Dict) -> Optional[float]:
    """Net result of one trade: booked (realized minus the entry fee, since
    exit fees are already netted into realized_pnl) if closed; if open, the
    same as if it closed at the mark now. None if an open trade has no mark."""
    realized = p["realized_pnl"] or 0.0
    fee = p["commission_paid"] or 0.0
    if p["status"] == "CLOSED":
        return realized - fee
    if p["mark"] is None:
        return None
    direction = 1.0 if p["side"] == "LONG" else -1.0
    return realized - fee + (p["mark"] - p["entry"]) * p["size"] * direction


def _score(rows: List[Dict], funding: float, now: datetime) -> Dict:
    closed = [p for p in rows if p["status"] == "CLOSED"]
    open_ = [p for p in rows if p["status"] != "CLOSED"]
    results = [(p, r) for p in rows if (r := trade_result(p)) is not None]
    closed_net = sum(trade_result(p) for p in closed)
    open_marked = [(p, r) for p, r in results if p["status"] != "CLOSED"]
    open_net = sum(r for _, r in open_marked)

    values = [r for _, r in results]
    expectancy = statistics.fmean(values) if values else None
    # 95% range for the average (normal approximation): whether the edge is
    # distinguishable from zero yet, not just its sign.
    ci = None
    if len(values) >= 2:
        half = 1.96 * statistics.stdev(values) / math.sqrt(len(values))
        ci = [expectancy - half, expectancy + half]

    def margin(p):
        return p["size"] * p["entry"] / (p["leverage"] or 1.0)

    bands = [{"label": label, "closed": 0, "open": 0} for _, _, label in ADVERSE_BANDS]
    closed_depths, open_depths = [], []
    for p in rows:
        if p.get("adverse_pct") is None:
            continue
        depth = max(0.0, -p["adverse_pct"])
        bands[_band(depth)]["closed" if p["status"] == "CLOSED" else "open"] += 1
        (closed_depths if p["status"] == "CLOSED" else open_depths).append(depth)

    winners = [p for p in closed if trade_result(p) > 0]
    hit_times = [(p["closed_at"] - p["opened_at"]).total_seconds() for p in winners if p["closed_at"] and p["opened_at"]]
    leverage = statistics.fmean([p["leverage"] for p in rows]) if rows else None

    return {
        "net_total": closed_net + open_net + funding,
        "closed_net": closed_net,
        "open_net": open_net,
        "funding": funding,
        "closed_trades": len(closed),
        "open_trades": len(open_),
        "open_unpriced": len(open_) - len(open_marked),
        "closed_win_rate": (len(winners) / len(closed) * 100.0) if closed else None,
        # Every trade, open ones counted at the mark as if closed now.
        "win_rate_now": (sum(1 for v in values if v > 0) / len(values) * 100.0) if values else None,
        "expectancy": expectancy,
        "expectancy_ci": ci,
        "trades_counted": len(values),
        "leverage": leverage,
        "adverse": {
            "bands": bands,
            "avg_closed_pct": statistics.fmean(closed_depths) if closed_depths else None,
            "worst_closed_pct": max(closed_depths, default=None),
            "worst_open_pct": max(open_depths, default=None),
            "measured": len(closed_depths) + len(open_depths),
        },
        "time_to_target": {
            "median_seconds": _percentile(hit_times, 0.5),
            "p90_seconds": _percentile(hit_times, 0.9),
        },
        "open_over_24h": sum(1 for p in open_ if p["opened_at"] and (now - p["opened_at"]).total_seconds() > LONG_HOLD_SECONDS),
        "margin_open": sum(margin(p) for p in open_),
        "margin_in_losers": sum(margin(p) for p, r in open_marked if r < 0),
    }


def compute_scorecard(positions: Sequence[Dict], funding_by_symbol: Dict[str, float], now: datetime) -> Dict:
    """
    `positions`: one dict per position (closed in the period, plus every
    open one) with strategy_id, symbol, side ('LONG'/'SHORT'), size, entry,
    leverage, status, realized_pnl, commission_paid, opened_at, closed_at,
    mark (None if unknown) and adverse_pct (the worst move against the entry
    while held, in % of price, negative; None if no candles cover it).
    `funding_by_symbol`: funding paid (negative) or received per symbol in
    the period; each symbol's goes to the strategy trading it (one bot per
    coin), or to the total only if no listed position is on that coin.
    """
    by_strategy: Dict[str, List[Dict]] = {}
    for p in positions:
        by_strategy.setdefault(p["strategy_id"] or "unknown", []).append(p)
    symbol_owner = {p["symbol"]: sid for sid, rows in by_strategy.items() for p in rows}

    funding_by_strategy: Dict[str, float] = {}
    for symbol, amount in funding_by_symbol.items():
        owner = symbol_owner.get(symbol)
        if owner is not None:
            funding_by_strategy[owner] = funding_by_strategy.get(owner, 0.0) + amount

    strategies = [
        {"strategy_id": sid, **_score(rows, funding_by_strategy.get(sid, 0.0), now)}
        for sid, rows in by_strategy.items()
    ]
    strategies.sort(key=lambda s: s["net_total"], reverse=True)
    total = _score(list(positions), sum(funding_by_symbol.values()), now)
    return {"strategies": strategies, "total": total}


def compare_with_binance(ledger: Dict, binance: Dict) -> Dict:
    """
    Ledger vs Binance over the same period. `ledger` and `binance` each hold
    wallet (realized P&L net of every fee) and funding; the ledger's wallet
    must match Binance's REALIZED_PNL + COMMISSION income to the cent.
    Unrealized P&L is reported alongside but not judged: the ledger prices
    at the last trade, Binance at the mark price.
    """
    wallet_gap = ledger["wallet"] - binance["wallet"]
    funding_gap = ledger["funding"] - binance["funding"]
    return {
        "matches": abs(wallet_gap) <= 0.5 and abs(funding_gap) <= 0.1,
        "wallet_gap": wallet_gap,
        "funding_gap": funding_gap,
        "ledger": ledger,
        "binance": binance,
    }
