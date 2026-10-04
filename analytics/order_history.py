import statistics
from datetime import datetime
from typing import Dict, List, Optional, Sequence

from analytics.trade_history import floor_bucket, next_bucket, pick_bucket

# Order statuses that are finished (or, for PARTIALLY_FILLED, have at least
# traded) -- what Order History lists. NEW / PENDING_NEW belong to Open Orders.
STATUS_GROUPS = {
    "FILLED": "filled",
    "PARTIALLY_FILLED": "partial",
    "CANCELED": "cancelled",
    "REJECTED": "rejected",
    "EXPIRED": "expired",
}


def slippage_pct(side: str, expected: float, filled: float) -> Optional[float]:
    """How much worse than the expected price an order filled, in percent:
    positive means it cost money (paid more on a buy, got less on a sell),
    negative means price improvement. The expected price is the signal price
    for a market order and the trigger price for a stop / take-profit."""
    if not expected or not filled:
        return None
    move = (filled - expected) / expected * 100.0
    return move if side == "BUY" else -move


def outcome_group(order: Dict) -> str:
    """The order's outcome for Order History: its status group, except an
    order that ended (cancelled, expired, rejected) after filling part of its
    size counts as partial -- a limit entry cancelled at its timeout with a
    position for what filled is a partial fill, not a cancellation."""
    group = STATUS_GROUPS[order["status"]]
    if group in ("cancelled", "expired", "rejected") and (order.get("filled_pct") or 0) > 0:
        return "partial"
    return group


def entry_fill_rate_pct(orders: Sequence[Dict]) -> Optional[float]:
    """Share of the money entry orders set out to invest that they actually
    invested (filled notional / ordered notional) -- what a fill rate means for
    sizing. Counting orders instead read 51% when 72 of 77 "cancelled" entries
    had in fact opened positions, at a median 10% of their size (4 Oct 2026).
    Exits are left out: a take-profit replaced on a resize ends cancelled
    without that saying anything about fills. None without entries."""
    entries = [o for o in orders if o.get("leg") == "ENTRY" and o.get("ordered_total")]
    wanted = sum(o["ordered_total"] for o in entries)
    if not wanted:
        return None
    got = sum(o["total"] for o in entries if o["slippage_pct"] is not None or (o.get("filled_pct") or 0) > 0)
    return got / wanted * 100.0


def summarize_orders(orders: Sequence[Dict], now: datetime) -> Dict:
    """
    Headline figures and a time series for the Order History tab. Each order
    dict needs type, status, leg, total (filled notional if it traded, else
    ordered), ordered_total, filled_pct, slippage_pct and cost (both None
    unless it filled), fill_seconds (None unless it filled) and completed
    (datetime).
    """
    filled = [o for o in orders if o["slippage_pct"] is not None]
    counts = {"all": len(orders), **{g: 0 for g in STATUS_GROUPS.values()}}
    for o in orders:
        counts[outcome_group(o)] += 1

    fill_times = [o["fill_seconds"] for o in filled if o["fill_seconds"] is not None]
    market_times = [o["fill_seconds"] for o in filled if o["type"] == "MARKET" and o["fill_seconds"] is not None]
    worst = max(filled, key=lambda o: o["slippage_pct"]) if filled else None

    by_type: Dict[str, List[float]] = {}
    for o in filled:
        by_type.setdefault(o["type"], []).append(o["slippage_pct"])

    series: List[Dict] = []
    bucket = None
    if orders:
        first = min(o["completed"] for o in orders)
        bucket = pick_bucket(now - first)
        cursor, end = floor_bucket(first, bucket), floor_bucket(now, bucket)
        slots: Dict[datetime, Dict] = {}
        while cursor <= end:
            slots[cursor] = {"time": cursor.isoformat() + "Z", "orders": 0, "notional": 0.0, "_slip": {}}
            cursor = next_bucket(cursor, bucket)
        for o in orders:
            slot = slots.get(floor_bucket(o["completed"], bucket))
            if slot is None:
                continue
            slot["orders"] += 1
            slot["notional"] += o["total"]
            if o["slippage_pct"] is not None:
                slot["_slip"].setdefault(o["type"], []).append(o["slippage_pct"])
        for slot in slots.values():
            # One key per order type (slip_MARKET, slip_TAKE_PROFIT_MARKET)
            # so a chart can draw a line each; None where nothing filled.
            for order_type in by_type:
                vals = slot["_slip"].get(order_type)
                slot[f"slip_{order_type}"] = statistics.fmean(vals) if vals else None
            del slot["_slip"]
        series = list(slots.values())

    return {
        "counts": counts,
        "notional": sum(o["total"] for o in orders),
        "fill_rate_pct": entry_fill_rate_pct(orders),
        "avg_slippage_pct": statistics.fmean(o["slippage_pct"] for o in filled) if filled else None,
        "cost_impact": sum(o["cost"] for o in filled),
        "slippage_by_type": {t: statistics.fmean(v) for t, v in by_type.items()},
        "worst_fill": {"id": worst["id"], "symbol": worst["symbol"], "slippage_pct": worst["slippage_pct"]} if worst else None,
        "avg_fill_seconds": statistics.fmean(fill_times) if fill_times else None,
        "market_fill_seconds": statistics.fmean(market_times) if market_times else None,
        "slowest_fill_seconds": max(fill_times) if fill_times else None,
        "bucket": bucket,
        "series": series,
    }
