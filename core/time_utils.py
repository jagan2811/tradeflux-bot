from datetime import date, datetime, time, timezone


def utcnow() -> datetime:
    """
    Naive UTC "now" — a non-deprecated drop-in replacement for the
    removed datetime.utcnow(). Every DateTime column and every
    naive-vs-naive comparison in this codebase assumes a naive UTC value
    (no tzinfo attached), so this intentionally strips tzinfo rather than
    returning an aware datetime — switching to aware values everywhere
    would also require migrating every DateTime column to TIMESTAMPTZ and
    every comparison at the same time, a much larger and riskier change.
    """
    return datetime.now(timezone.utc).replace(tzinfo=None)


def utcfromtimestamp(ts: float) -> datetime:
    """
    Naive UTC datetime from a Unix timestamp — a non-deprecated drop-in
    replacement for the removed datetime.utcfromtimestamp(). Same
    naive-UTC rationale as utcnow() above.
    """
    return datetime.fromtimestamp(ts, tz=timezone.utc).replace(tzinfo=None)


def to_epoch_ms(dt: datetime) -> int:
    """
    Epoch milliseconds for a naive datetime that's already UTC (every
    DateTime column in this codebase is -- see utcnow()'s docstring).
    NEVER call dt.timestamp() directly on one of these: Python silently
    treats a naive datetime as LOCAL time in that call, which previously
    produced a real, live bug (quality_guard.py's tick-drift check
    rejected every single tick on a UTC+5:30 machine because of exactly
    this). Explicitly attaching tzinfo=utc first is what makes this safe.
    """
    return int(dt.replace(tzinfo=timezone.utc).timestamp() * 1000)


def trading_day() -> date:
    """
    Today's trading day: the UTC date, matching Binance's own daily
    boundary. The daily loss limit and its starting-equity baseline roll
    over at 00:00 UTC. (They used date.today() -- the host's local date --
    which on this UTC+5:30 machine rolled over at local midnight.)
    """
    return utcnow().date()


def trading_day_start() -> datetime:
    """Start of today's trading day as naive UTC (see trading_day)."""
    return datetime.combine(trading_day(), time.min)
