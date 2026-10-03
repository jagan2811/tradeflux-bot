"""
The monitor alerts when the trading engine stops getting prices. On 2-3 Oct
2026 it went 11 hours with every price dropped as stale and nothing alerted:
the socket's own alert counts failed connects, and every connect succeeded.
"""
from datetime import timedelta

import pytest
from sqlalchemy import text

import apps.worker.monitor_loop as monitor_loop
from apps.worker.monitor_loop import SystemMonitor
from core.time_utils import utcnow


@pytest.fixture
def alerts(monkeypatch):
    sent = []

    async def capture(title, message, level="critical"):
        sent.append((title, message))

    monkeypatch.setattr(monitor_loop, "send_alert", capture)
    return sent


def _monitor(ages_by_check):
    """A monitor whose candle ages come from `ages_by_check`, one dict per check."""
    monitor = SystemMonitor()
    script = iter(ages_by_check)

    async def ages():
        return next(script)

    monitor._candle_ages = ages
    return monitor


FRESH = {f"C{i}USDT": 30.0 for i in range(10)}
ALL_STALE = {f"C{i}USDT": 6000.0 for i in range(10)}


async def test_it_alerts_when_prices_stop_and_again_when_they_come_back(alerts):
    monitor = _monitor([FRESH, ALL_STALE, ALL_STALE, FRESH])
    for _ in range(4):
        await monitor._check_market_data()
    assert [t for t, _ in alerts] == ["Market data stopped", "Market data back"]
    assert "10 of 10 coins" in alerts[0][1] and "100 min old" in alerts[0][1]


async def test_it_reminds_while_prices_stay_stale(alerts):
    monitor = _monitor([ALL_STALE, ALL_STALE])
    await monitor._check_market_data()
    monitor._market_data_alerted_at -= monitor.MARKET_DATA_REMIND_SECONDS
    await monitor._check_market_data()
    assert [t for t, _ in alerts] == ["Market data stopped", "Market data stopped"]


async def test_one_quiet_coin_is_not_an_outage(alerts):
    one_quiet = {**FRESH, "C0USDT": 6000.0}                 # 1 of 10, under the 20% share
    two_quiet = {**one_quiet, "C1USDT": None}               # 2 of 10: never stored counts as stale
    monitor = _monitor([one_quiet, two_quiet])
    await monitor._check_market_data()
    assert alerts == []
    await monitor._check_market_data()
    assert [t for t, _ in alerts] == ["Market data stopped"] and "C0USDT, C1USDT" in alerts[0][1]


async def test_no_roster_or_a_failed_read_says_nothing(alerts):
    monitor = _monitor([{}])
    await monitor._check_market_data()

    async def broken():
        raise RuntimeError("db down")

    monitor._candle_ages = broken
    await monitor._check_market_data()
    assert alerts == []


# --- The query, against the test DB -------------------------------------------------------------

@pytest.fixture
async def roster(db_session):
    symbols = ["ZZMDFRESHUSDT", "ZZMDSTALEUSDT", "ZZMDNONEUSDT", "ZZMDNEWUSDT"]

    async def clean():
        await db_session.execute(text("DELETE FROM candlesticks WHERE symbol = ANY(:s)"), {"s": symbols})
        await db_session.execute(text("DELETE FROM engine_bots WHERE symbol = ANY(:s)"), {"s": symbols})
        await db_session.commit()

    await clean()
    now = utcnow()
    for i, symbol in enumerate(symbols):
        # ZZMDNEWUSDT was only just loaded: not judged yet.
        loaded = now if symbol == "ZZMDNEWUSDT" else now - timedelta(minutes=30)
        await db_session.execute(text("""
            INSERT INTO engine_bots (bot_id, symbol, strategy_id, instance_id, loaded_at, warmed, reported_at)
            VALUES (:id, :s, 'TEST', 'test', :loaded, TRUE, :now)
        """), {"id": 990001 + i, "s": symbol, "loaded": loaded, "now": now})
    for symbol, age in (("ZZMDFRESHUSDT", 40), ("ZZMDSTALEUSDT", 900)):
        await db_session.execute(text("""
            INSERT INTO candlesticks (symbol, interval, timestamp, open, high, low, close, volume)
            VALUES (:s, '1m', :t, 1, 1, 1, 1, 1)
        """), {"s": symbol, "t": now - timedelta(seconds=age)})
    await db_session.commit()
    yield symbols
    await clean()


async def test_candle_ages_read_the_newest_candle_of_each_engine_coin(roster):
    ages = await SystemMonitor()._candle_ages()
    assert ages["ZZMDFRESHUSDT"] == pytest.approx(40, abs=5)
    assert ages["ZZMDSTALEUSDT"] == pytest.approx(900, abs=5)
    assert ages["ZZMDNONEUSDT"] is None
    assert "ZZMDNEWUSDT" not in ages, "a coin loaded moments ago has had no chance to store a candle"
