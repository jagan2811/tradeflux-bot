"""
The Dashboard equity curve's marking prices (_closes_by_symbol): the last 1m
close per hour or day per coin, now by index lookups instead of sorting every
1-minute candle of the window (11 s for 1D, 32 s for 1W, 85 s for 1M on the
1-vCPU server, so the range buttons looked broken). The result must be
exactly what the old query gave.
"""
from datetime import datetime, timedelta

import pytest
from sqlalchemy import text

import apps.api.api_server as api_server
from apps.api.api_server import _closes_by_symbol

SYMBOLS = ["ZZEQCAUSDT", "ZZEQCBUSDT", "ZZEQCCUSDT"]
NOW = datetime(2026, 9, 10, 15, 42, 30)


async def _old_query(session, symbols, since, unit):
    """The query _closes_by_symbol replaced, kept as the reference."""
    rows = (await session.execute(text("""
        SELECT DISTINCT ON (symbol, date_trunc(:unit, timestamp)) symbol, timestamp, close
        FROM candlesticks
        WHERE symbol = ANY(:symbols) AND interval = '1m' AND timestamp >= :since
        ORDER BY symbol, date_trunc(:unit, timestamp), timestamp DESC
    """), {"unit": unit, "symbols": list(symbols), "since": since})).fetchall()
    closes: dict = {}
    for symbol, ts, close in rows:
        closes.setdefault(symbol, []).append((ts, float(close)))
    return closes


@pytest.fixture
async def candles(db_session, monkeypatch):
    monkeypatch.setattr(api_server, "utcnow", lambda: NOW)

    async def wipe():
        await db_session.execute(text("DELETE FROM candlesticks WHERE symbol = ANY(:s)"), {"s": SYMBOLS})
        await db_session.commit()

    await wipe()
    rows = []
    start = NOW - timedelta(days=9, hours=5)
    for i in range(int((NOW - start).total_seconds() // 60) + 1):
        t = start + timedelta(minutes=i)
        if (i // 173) % 6 == 4:                       # stretches with no candles at all
            continue
        for k, sym in enumerate(SYMBOLS):
            if k == 1 and i % 7:                      # a coin that trades only now and then
                continue
            if k == 2 and i < 3000:                   # a coin listed later
                continue
            rows.append({"s": sym, "t": t, "c": 50 + k + (i % 97) * 0.01})
    # Another interval on the same coin must be ignored.
    rows_5m = [{"s": SYMBOLS[0], "t": NOW - timedelta(minutes=3), "c": 999.0}]
    await db_session.execute(text("""
        INSERT INTO candlesticks (symbol, timestamp, interval, open, high, low, close, volume, is_closed)
        VALUES (:s, :t, '1m', :c, :c, :c, :c, 1, TRUE)
    """), rows)
    await db_session.execute(text("""
        INSERT INTO candlesticks (symbol, timestamp, interval, open, high, low, close, volume, is_closed)
        VALUES (:s, :t, '5m', :c, :c, :c, :c, 1, TRUE)
    """), rows_5m)
    await db_session.commit()
    yield db_session
    await wipe()


@pytest.mark.parametrize("since_ago, unit", [
    (timedelta(days=2), "hour"),                      # 1D window (+ a day before)
    (timedelta(days=8, minutes=17), "hour"),          # 1W, starting mid-hour
    (timedelta(days=9, hours=7), "day"),              # 1M and longer
    (timedelta(hours=3, minutes=1), "hour"),
])
async def test_closes_match_the_old_query(candles, since_ago, unit):
    since = NOW - since_ago
    new = await _closes_by_symbol(candles, SYMBOLS, since, unit)
    old = await _old_query(candles, SYMBOLS, since, unit)
    assert new == old
    assert set(new) == set(SYMBOLS) and sum(len(v) for v in new.values()) > 3


async def test_no_symbols_or_no_candles(candles):
    assert await _closes_by_symbol(candles, [], NOW - timedelta(days=1), "hour") == {}
    assert await _closes_by_symbol(candles, ["ZZNOCANDLESUSDT"], NOW - timedelta(days=1), "hour") == {}
