from datetime import datetime
from typing import Dict, List, Sequence


def summarize_holdings(positions: Sequence[Dict]) -> Dict:
    """
    Groups open positions by symbol for the Dashboard's holdings table and
    allocation donut. Each position dict needs symbol, side ('LONG'/'SHORT'),
    size, entry, mark (current price, or None if unknown) and leverage.

    Allocation is by notional value (size x mark), the exposure each asset
    actually carries -- not by margin, which leverage would distort.
    """
    by_symbol: Dict[str, Dict] = {}
    for p in positions:
        mark = p["mark"] if p["mark"] is not None else p["entry"]
        notional = p["size"] * mark
        direction = 1.0 if p["side"] == "LONG" else -1.0
        row = by_symbol.setdefault(p["symbol"], {
            "symbol": p["symbol"], "side": p["side"], "size": 0.0, "value": 0.0,
            "cost": 0.0, "unrealized": 0.0, "margin": 0.0, "mark": mark, "positions": 0,
        })
        row["size"] += p["size"]
        row["value"] += notional
        row["cost"] += p["size"] * p["entry"]
        row["unrealized"] += direction * (mark - p["entry"]) * p["size"]
        row["margin"] += notional / (p["leverage"] or 1.0)
        row["positions"] += 1

    total_value = sum(r["value"] for r in by_symbol.values())
    rows = sorted(by_symbol.values(), key=lambda r: r["value"], reverse=True)
    for r in rows:
        r["avg_entry"] = r["cost"] / r["size"] if r["size"] else None
        r["allocation_pct"] = r["value"] / total_value * 100.0 if total_value else 0.0
        del r["cost"]

    return {
        "rows": rows,
        "total_value": total_value,
        "total_unrealized": sum(r["unrealized"] for r in rows),
        "total_margin": sum(r["margin"] for r in rows),
    }


def summarize_monthly_pnl(closed: Sequence[Dict], now: datetime, months: int = 8) -> Dict:
    """
    Net realized P/L per calendar month for the last `months` months
    (including the current one, zero-filled so the bar chart's axis is
    stable), plus best/worst trade and month and the overall win rate.
    Each closed dict needs symbol, net_pnl and closed_at.
    """
    keys = []
    y, m = now.year, now.month
    for _ in range(months):
        keys.append((y, m))
        y, m = (y, m - 1) if m > 1 else (y - 1, 12)
    keys.reverse()
    totals = {k: 0.0 for k in keys}
    counts = {k: 0 for k in keys}
    for t in closed:
        k = (t["closed_at"].year, t["closed_at"].month)
        if k in totals:
            totals[k] += t["net_pnl"]
            counts[k] += 1

    series = [{"year": k[0], "month": k[1], "pnl": totals[k], "trades": counts[k]} for k in keys]
    traded = [s for s in series if s["trades"]]
    best_trade = max(closed, key=lambda t: t["net_pnl"], default=None)
    worst_trade = min(closed, key=lambda t: t["net_pnl"], default=None)

    def trade_view(t):
        return {"symbol": t["symbol"], "pnl": t["net_pnl"], "closed_at": t["closed_at"].isoformat() + "Z"} if t else None

    return {
        "months": series,
        "best_trade": trade_view(best_trade),
        "worst_trade": trade_view(worst_trade) if len(closed) > 1 else None,
        "best_month": max(traded, key=lambda s: s["pnl"], default=None),
        "worst_month": min(traded, key=lambda s: s["pnl"], default=None) if len(traded) > 1 else None,
        "win_rate": (sum(1 for t in closed if t["net_pnl"] > 0) / len(closed) * 100.0) if closed else None,
    }
