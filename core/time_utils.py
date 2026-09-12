from datetime import datetime, timezone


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
