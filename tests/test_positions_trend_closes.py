"""
The Positions trend chart's bucket closes (_bucket_closes): one index lookup
per coin and bucket instead of reading and sorting every 1-minute candle of
the window, which took ~28 s for "Last 7 days" on the 1-vCPU server (the
filter looked broken: the old line stayed up that long). The result must be
exactly what the old query gave.
"""
from datetime import datetime, timedelta

import pytest
from sqlalchemy import text

from analytics.positions_trend import bucket_ends
from apps.api.api_server import _bucket_closes

SYMBOLS = ["ZZTRENDAUSDT", "ZZTRENDBUSDT"]
NOW = datetime(2026, 9, 3, 11, 37, 20)


async def _old_query(session, symbols, since, now, step):
    """The query _bucket_closes replaced, kept as the reference."""
    closes: dict = {}
    for r in (await session.execute(text("""
        SELECT DISTINCT ON (symbol, b) symbol, b, close FROM (
            SELECT symbol, close, timestamp,
                   CEIL(EXTRACT(EPOCH FROM timestamp) / :step) AS b
            FROM candlesticks
            WHERE symbol = ANY(:symbols) AND timestamp > :since AND timestamp <= :now
        ) x
        ORDER BY symbol, b, timestamp DESC
    """), {"symbols": symbols, "since": since, "now": now, "step": step})).mappings().fetchall():
        end = datetime(1970, 1, 1) + timedelta(seconds=int(r["b"]) * step)
        closes.setdefault(r["symbol"], {})[min(end, now)] = float(r["close"])
    return closes


@pytest.fixture
async def candles(db_session):
    async def wipe():
        await db_session.execute(text("DELETE FROM candlesticks WHERE symbol = ANY(:s)"), {"s": SYMBOLS})
        await db_session.commit()

    await wipe()
    rows = []
    start = NOW - timedelta(days=7, hours=3)
    for i in range(0, int((NOW - start).total_seconds() // 60) + 1):
        t = start + timedelta(minutes=i)
        if (i // 97) % 5 == 3:          # gaps: whole stretches with no candles
            continue
        for k, sym in enumerate(SYMBOLS):
            if k == 1 and i % 3:        # the second coin trades only every 3rd minute
                continue
            rows.append({"s": sym, "t": t, "c": 100 + k * 10 + (i % 211) * 0.01})
    await db_session.execute(text("""
        INSERT INTO candlesticks (symbol, timestamp, interval, open, high, low, close, volume, is_closed)
        VALUES (:s, :t, '1m', :c, :c, :c, :c, 1, TRUE)
    """), rows)
    await db_session.commit()
    yield db_session
    await wipe()


@pytest.mark.parametrize("span, step", [(timedelta(hours=24), 900), (timedelta(days=7), 7200)])
async def test_bucket_closes_match_the_old_query(candles, span, step):
    since = NOW - span
    buckets = bucket_ends(since, NOW, step)
    new = await _bucket_closes(candles, SYMBOLS, buckets, since)
    old = await _old_query(candles, SYMBOLS, since, NOW, step)
    assert new == old
    assert set(new) == set(SYMBOLS) and sum(len(v) for v in new.values()) > 10
    # Every key is one of the chart's bucket ends, the last being "now".
    assert all(t in set(buckets) for series in new.values() for t in series)


async def test_no_candles_means_no_closes(db_session):
    since = NOW - timedelta(hours=24)
    assert await _bucket_closes(db_session, ["ZZNOCANDLESUSDT"], bucket_ends(since, NOW, 900), since) == {}
