"""
Portfolio-level history of open positions for the Positions tab's trend
chart and KPI sparklines: at each bucket end, how many positions were
open, their notional and their combined unrealized P/L -- rebuilt from
each position's open/close times and the 1-minute candle closes, since
none of this is stored as a time series.
"""
from datetime import datetime
from typing import Dict, List, Optional, Sequence


def build_positions_trend(
    positions: Sequence[Dict],
    closes: Dict[str, Dict[datetime, float]],
    buckets: Sequence[datetime],
    initial_closes: Optional[Dict[str, float]] = None,
) -> List[Dict]:
    """
    positions: dicts with symbol, side ('LONG'/'SHORT'), size, entry,
    opened_at and closed_at (None while still open). closes: per symbol,
    the last candle close in each bucket (keyed by the bucket's end time);
    a bucket with no candle carries the previous close forward (seeded by
    initial_closes, the last close before the window), and a position with
    no price yet is valued at its entry (flat).
    """
    points = []
    last_close: Dict[str, float] = dict(initial_closes or {})
    for end in buckets:
        for symbol, series in closes.items():
            if end in series:
                last_close[symbol] = series[end]
        count, notional, unrealized = 0, 0.0, 0.0
        for p in positions:
            opened, closed = p["opened_at"], p["closed_at"]
            if opened is None or opened > end or (closed is not None and closed <= end):
                continue
            price = last_close.get(p["symbol"], p["entry"])
            direction = 1.0 if p["side"] == "LONG" else -1.0
            count += 1
            notional += price * p["size"]
            unrealized += direction * (price - p["entry"]) * p["size"]
        points.append({
            "time": end.isoformat() + "Z",
            "open_positions": count,
            "notional": notional,
            "unrealized_pnl": unrealized,
        })
    return points


def bucket_ends(start: datetime, end: datetime, step_seconds: int) -> List[datetime]:
    """Bucket end times from the first boundary after `start` through `end`."""
    from datetime import timedelta
    step = timedelta(seconds=step_seconds)
    epoch = datetime(1970, 1, 1)
    first = epoch + step * (int((start - epoch) / step) + 1)
    out = []
    t = first
    while t <= end:
        out.append(t)
        t += step
    if not out or out[-1] < end:
        out.append(end)
    return out


def change_pct(points: Sequence[Dict], key: str) -> Optional[float]:
    """Percent change of `key` from the first to the last point (None when
    the first value is zero)."""
    if len(points) < 2 or not points[0][key]:
        return None
    return (points[-1][key] - points[0][key]) / abs(points[0][key]) * 100.0
