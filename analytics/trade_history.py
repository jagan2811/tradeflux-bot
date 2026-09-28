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

    Realised P/L is reported net of fees, on the same basis as the
    Dashboard's P&L Composition: an exit's net is its gross price P/L minus
    its own fee and its share of the position's opening fee
    (entry_fee_share, pro-rated by quantity; optional, 0 when absent). The
    fee total is also split into fees on closed trades, fees on entries
    whose position is still open (position_open), and anything else.
    """
    exits = [f for f in fills if f["role"] == "Exit" and f["realized_pnl"] is not None]
    volume = sum(f["total"] for f in fills)
    fees = sum(f["fee"] for f in fills)
    realized = sum(f["realized_pnl"] for f in exits)
    trade_fees = sum(f["fee"] + (f.get("entry_fee_share") or 0.0) for f in exits)
    net_by_exit = [(f, f["realized_pnl"] - f["fee"] - (f.get("entry_fee_share") or 0.0)) for f in exits]
    best = max(net_by_exit, key=lambda x: x[1]) if exits else None
    worst = min(net_by_exit, key=lambda x: x[1]) if exits else None
    fees_open = sum(f["fee"] for f in fills if f["role"] == "Entry" and f.get("position_open"))
    fees_closed = sum(
        f["fee"] for f in fills
        if f["role"] == "Exit" or (f["role"] == "Entry" and f.get("has_position") and not f.get("position_open"))
    )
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
        "gross_realized_pnl": realized,
        "trade_fees": trade_fees,
        "realized_pnl": realized - trade_fees,
        "fees_closed": fees_closed,
        "fees_open": fees_open,
        "fees_other": fees - fees_closed - fees_open,
        "profitable_exits_pct": sum(1 for _, net in net_by_exit if net > 0) / len(exits) * 100.0 if exits else None,
        "best_fill": {"symbol": best[0]["symbol"], "pnl": best[1]} if best else None,
        "worst_fill": {"symbol": worst[0]["symbol"], "pnl": worst[1]} if worst else None,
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
