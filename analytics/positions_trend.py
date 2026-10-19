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


# Ranges the Positions trend chart offers. 24H and 7D keep their fixed
# buckets (15 min, 2 h); the longer ones pick the smallest of these steps
# that keeps the chart to TREND_MAX_POINTS points.
TREND_RANGES = ("24H", "7D", "1M", "YTD", "1Y", "ALL")
TREND_MAX_POINTS = 120
_FIXED_STEPS = {"24H": 900, "7D": 7200}
_NICE_STEPS = (900, 1800, 3600, 7200, 14400, 21600, 43200, 86400, 172800, 259200,
               345600, 604800, 1209600, 2592000)


def trend_window(range_key: str, now: datetime, first_opened_at: Optional[datetime] = None):
    """(since, step_seconds) for a range. YTD starts at 1 January (UTC);
    ALL at the first position ever opened, or the last 24 h when there is
    none yet (or it's more recent than that)."""
    from datetime import timedelta
    key = range_key if range_key in TREND_RANGES else "24H"
    spans = {"24H": timedelta(hours=24), "7D": timedelta(days=7),
             "1M": timedelta(days=30), "1Y": timedelta(days=365)}
    if key == "YTD":
        since = datetime(now.year, 1, 1)
    elif key == "ALL":
        since = first_opened_at if first_opened_at is not None else now - timedelta(hours=24)
        since = min(since, now - timedelta(hours=24))
    else:
        since = now - spans[key]
    if key in _FIXED_STEPS:
        return since, _FIXED_STEPS[key]
    seconds = max((now - since).total_seconds(), 1.0)
    step = next((s for s in _NICE_STEPS if seconds / s <= TREND_MAX_POINTS), _NICE_STEPS[-1])
    return since, step


def change_pct(points: Sequence[Dict], key: str) -> Optional[float]:
    """Percent change of `key` from the first to the last point (None when
    the first value is zero)."""
    if len(points) < 2 or not points[0][key]:
        return None
    return (points[-1][key] - points[0][key]) / abs(points[0][key]) * 100.0
