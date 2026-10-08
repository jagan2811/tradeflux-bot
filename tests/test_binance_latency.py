"""
The dashboard header's Binance latency: the trading engine times a ping to
Binance every 15 s and publishes the median of the last 5 through
engine_health -> /api/health (binance_latency_ms). The header used to show
only the browser's own round trip to the server (India -> Tokyo, ~280 ms),
which says nothing about how fast the bot reaches Binance.
"""
import asyncio
from types import SimpleNamespace

from sqlalchemy import text

import apps.worker.trading_engine as trading_engine
from apps.worker.trading_engine import TradingEngine
from execution.brokers.binance_rest import BinanceRestClient
from tests.test_health_and_account import _all_up, health  # noqa: F401  (health is a fixture)


def _engine(rest):
    engine = SimpleNamespace(broker=SimpleNamespace(rest=rest), is_running=True,
                             _binance_latency_samples=trading_engine.deque(maxlen=trading_engine._BINANCE_LATENCY_SAMPLES))
    engine.binance_latency_ms = lambda: TradingEngine.binance_latency_ms(engine)
    engine.measure = lambda: TradingEngine._measure_binance_latency(engine)
    return engine


async def test_ping_ms_times_one_unretried_ping(monkeypatch):
    calls = []

    async def fake_request(self, method, endpoint, params=None, signed=True, retryable=False, quiet=False):
        calls.append((method, endpoint, signed, retryable))
        await asyncio.sleep(0.02)
        return {}

    monkeypatch.setattr(BinanceRestClient, "_request", fake_request)
    ms = await BinanceRestClient().ping_ms()
    assert calls == [("GET", "/fapi/v1/ping", False, False)]
    assert 15 <= ms < 500


async def test_the_engine_reports_the_median_of_its_last_five_pings(monkeypatch):
    monkeypatch.setattr(trading_engine, "_BINANCE_LATENCY_INTERVAL_SECONDS", 0)
    timings = iter([70.0, 72.0, 900.0, 68.0, 71.0, 69.0])
    engine = None

    class Rest:
        async def ping_ms(self):
            try:
                return next(timings)
            except StopIteration:
                engine.is_running = False
                raise RuntimeError("done")

    engine = _engine(Rest())
    assert engine.binance_latency_ms() is None              # nothing measured yet
    await engine.measure()
    # last five: 72, 900, 68, 71, 69 -> one slow round trip doesn't move it
    assert engine.binance_latency_ms() == 71.0


async def test_a_failed_ping_is_not_counted(monkeypatch):
    monkeypatch.setattr(trading_engine, "_BINANCE_LATENCY_INTERVAL_SECONDS", 0)
    results = iter([RuntimeError("timeout"), 80.0])
    engine = None

    class Rest:
        async def ping_ms(self):
            r = next(results, None)
            if r is None:
                engine.is_running = False
                raise RuntimeError("done")
            if isinstance(r, Exception):
                raise r
            return r

    engine = _engine(Rest())
    await engine.measure()
    assert list(engine._binance_latency_samples) == [80.0]


async def test_paper_mode_measures_nothing():
    engine = _engine(None)
    await engine.measure()                                 # returns straight away
    assert engine.binance_latency_ms() is None


async def test_health_reports_the_engines_binance_latency(health):
    client, session, _ = health
    await _all_up(session)
    await session.execute(text("UPDATE engine_health SET binance_latency_ms = 71.5 WHERE id = 1"))
    await session.commit()
    assert (await client.get("/api/health")).json()["binance_latency_ms"] == 71.5


async def test_health_has_no_binance_latency_while_the_engine_is_down(health):
    client, _, _ = health
    assert (await client.get("/api/health")).json()["binance_latency_ms"] is None
