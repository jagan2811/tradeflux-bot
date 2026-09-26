from datetime import datetime, timedelta
from typing import Dict, List, Sequence

# Chart bucket for a given history span: hourly up to two days, daily up to
# about three months, monthly beyond -- enough bars to show a shape without
# hundreds of slivers.
_HOURLY_MAX = timedelta(days=2)
_DAILY_MAX = timedelta(days=92)


def fill_realized_pnl(position_side: str, entry_price: float, fill_price: float, quantity: float) -> float:
    """Gross price P/L an exit fill locks in against the position's average
    entry. Fees are reported separately, per fill."""
    direction = 1.0 if position_side == "LONG" else -1.0
    return direction * (fill_price - entry_price) * quantity


def pick_bucket(span: timedelta) -> str:
    if span <= _HOURLY_MAX:
        return "hour"
    if span <= _DAILY_MAX:
        return "day"
    return "month"


def floor_bucket(ts: datetime, bucket: str) -> datetime:
    if bucket == "hour":
        return ts.replace(minute=0, second=0, microsecond=0)
    if bucket == "day":
        return ts.replace(hour=0, minute=0, second=0, microsecond=0)
    return ts.replace(day=1, hour=0, minute=0, second=0, microsecond=0)


def next_bucket(ts: datetime, bucket: str) -> datetime:
    if bucket == "hour":
        return ts + timedelta(hours=1)
    if bucket == "day":
        return ts + timedelta(days=1)
    return ts.replace(year=ts.year + 1, month=1) if ts.month == 12 else ts.replace(month=ts.month + 1)


def summarize_fills(fills: Sequence[Dict], now: datetime, top_pairs: int = 6) -> Dict:
    """
    Headline figures, a zero-filled volume/fill-count series and a
    per-pair volume breakdown for the Trade History tab. Each fill dict
    needs symbol, side ('BUY'/'SELL'), role ('Entry'/'Exit'), total
    (notional), fee, realized_pnl (None on entries) and time.
    """
    exits = [f for f in fills if f["role"] == "Exit" and f["realized_pnl"] is not None]
    volume = sum(f["total"] for f in fills)
    fees = sum(f["fee"] for f in fills)
    realized = sum(f["realized_pnl"] for f in exits)
    best = max(exits, key=lambda f: f["realized_pnl"]) if exits else None
    worst = min(exits, key=lambda f: f["realized_pnl"]) if exits else None
    largest = max(fills, key=lambda f: f["total"]) if fills else None

    series: List[Dict] = []
    bucket = None
    if fills:
        first = min(f["time"] for f in fills)
        bucket = pick_bucket(now - first)
        cursor, end = floor_bucket(first, bucket), floor_bucket(now, bucket)
        slots: Dict[datetime, Dict] = {}
        while cursor <= end:
            slots[cursor] = {"time": cursor.isoformat() + "Z", "volume": 0.0, "fills": 0}
            cursor = next_bucket(cursor, bucket)
        for f in fills:
            slot = slots.get(floor_bucket(f["time"], bucket))
            if slot is not None:
                slot["volume"] += f["total"]
                slot["fills"] += 1
        series = list(slots.values())

    by_pair: Dict[str, Dict] = {}
    for f in fills:
        row = by_pair.setdefault(f["symbol"], {"symbol": f["symbol"], "volume": 0.0, "fills": 0})
        row["volume"] += f["total"]
        row["fills"] += 1
    pairs = sorted(by_pair.values(), key=lambda r: r["volume"], reverse=True)

    days = max((now - min(f["time"] for f in fills)).total_seconds() / 86400.0, 1.0) if fills else None
    busiest = max(series, key=lambda s: s["volume"]) if series else None

    return {
        "counts": {
            "all": len(fills),
            "buy": sum(1 for f in fills if f["side"] == "BUY"),
            "sell": sum(1 for f in fills if f["side"] == "SELL"),
            "entry": sum(1 for f in fills if f["role"] == "Entry"),
            "exit": sum(1 for f in fills if f["role"] == "Exit"),
        },
        "volume": volume,
        "fees": fees,
        "fee_rate_pct": fees / volume * 100.0 if volume else None,
        "realized_pnl": realized,
        "net_realized_pnl": realized - fees,
        "profitable_exits_pct": sum(1 for f in exits if f["realized_pnl"] > 0) / len(exits) * 100.0 if exits else None,
        "best_fill": {"symbol": best["symbol"], "pnl": best["realized_pnl"]} if best else None,
        "worst_fill": {"symbol": worst["symbol"], "pnl": worst["realized_pnl"]} if worst else None,
        "largest_fill": largest["total"] if largest else None,
        "avg_fill": volume / len(fills) if fills else None,
        "fills_per_day": len(fills) / days if days else None,
        "bucket": bucket,
        "busiest": busiest,
        "series": series,
        "pairs": pairs[:top_pairs],
        "pairs_traded": len(pairs),
        "top_pair_share_pct": pairs[0]["volume"] / volume * 100.0 if pairs and volume else None,
    }
