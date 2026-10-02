"""
/api/positions/sparklines: each open position's price since it opened, in
equal time buckets (the last close of each), for the graph on its card.
"""
from datetime import timedelta

import httpx
from sqlalchemy import text

from core.time_utils import to_epoch_ms, utcnow


async def test_open_positions_get_their_price_since_opening_in_buckets(db_session, monkeypatch):
    from apps.api import api_server
    monkeypatch.setitem(api_server._SPARKLINE_CACHE, "data", None)
    opened = utcnow().replace(microsecond=0) - timedelta(minutes=100)
    await db_session.execute(text("DELETE FROM positions WHERE bot_id = 997"))
    await db_session.execute(text("DELETE FROM candlesticks WHERE symbol IN ('SPARKUSDT', 'SHUTUSDT')"))
    ids = []
    for symbol, status in (("SPARKUSDT", "OPEN"), ("SHUTUSDT", "CLOSED")):
        ids.append((await db_session.execute(text("""
            INSERT INTO positions (bot_id, strategy_id, symbol, side, size, avg_entry_price, realized_pnl, commission_paid, status, opened_at, updated_at)
            VALUES (997, 'TEST', :symbol, 'LONG', 1, 100, 0, 0, :status, :opened, :opened) RETURNING id
        """), {"symbol": symbol, "status": status, "opened": opened})).scalar())
        # One closed candle a minute from 10 minutes before opening; closes climb 100, 101, ...
        for i in range(-10, 100):
            await db_session.execute(text("""
                INSERT INTO candlesticks (symbol, timestamp, interval, open, high, low, close, volume, is_closed)
                VALUES (:symbol, :ts, '1m', 1, 1, 1, :close, 1, TRUE)
            """), {"symbol": symbol, "ts": opened + timedelta(minutes=i + 1) - timedelta(milliseconds=1), "close": 100 + i})
    await db_session.commit()
    try:
        transport = httpx.ASGITransport(app=api_server.app, client=("127.0.0.1", 50000))
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            data = (await client.get("/api/positions/sparklines", params={"points": 10})).json()
        series = data[str(ids[0])]
        assert str(ids[1]) not in data                                  # closed positions have no graph
        assert 9 <= len(series) <= 11                                    # ~10 buckets of ~10 minutes
        assert all(t >= to_epoch_ms(opened) for t, _ in series)          # nothing from before it opened
        assert [t for t, _ in series] == sorted(t for t, _ in series)
        closes = [c for _, c in series]
        assert closes == sorted(closes) and closes[-1] == 199            # each bucket's last close
    finally:
        await db_session.execute(text("DELETE FROM positions WHERE bot_id = 997"))
        await db_session.execute(text("DELETE FROM candlesticks WHERE symbol IN ('SPARKUSDT', 'SHUTUSDT')"))
        await db_session.commit()
