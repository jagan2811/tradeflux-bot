"""
Dashboard pushes, live-price writes and alerts happen off the trading paths
(#14/#17 in SAFETY_AUDIT_2026-10-02_REVISED.md). The market-data handler and
the signal worker used to await HTTP pushes (10 s timeout) and a database write
per tick, and fills and orders awaited every alert (5 s), whose HTTP status was
never checked -- a Discord rate limit silently lost it.
"""
import asyncio
import time

import httpx
import pytest
from sqlalchemy import text

import core.alerting as alerting
from apps.worker.trading_engine import TradingEngine
from core.config.settings import settings


# --- Alerts -----------------------------------------------------------------------------------

@pytest.fixture
def webhook(monkeypatch):
    """A fake webhook: `responses` are returned in turn (then 204s); every post is recorded."""
    calls, responses = [], []
    state = {"delay": 0.0}

    async def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request.read().decode())
        await asyncio.sleep(state["delay"])
        return responses.pop(0) if responses else httpx.Response(204)

    real_client = httpx.AsyncClient
    monkeypatch.setattr(alerting.httpx, "AsyncClient",
                        lambda timeout: real_client(transport=httpx.MockTransport(handler), timeout=timeout))
    monkeypatch.setattr(settings, "ALERT_WEBHOOK_URL", "https://hooks.example.test/x")
    return calls, responses, state


@pytest.fixture
async def worker():
    task = asyncio.create_task(alerting.run_alert_worker())
    await asyncio.sleep(0)
    yield task
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)


async def test_with_the_worker_running_an_alert_returns_at_once_and_is_delivered_in_order(webhook, worker):
    calls, _, state = webhook
    state["delay"] = 0.3                                  # a slow webhook
    started = time.monotonic()
    await alerting.send_alert("first", "a")
    await alerting.send_alert("second", "b")
    assert time.monotonic() - started < 0.1, "nobody waits on the webhook"

    await alerting.flush_alerts(5)
    assert ["first" in c for c in calls] == [True, False] and "second" in calls[1]


async def test_a_rate_limited_alert_is_retried_not_lost(webhook, worker):
    calls, responses, _ = webhook
    responses.append(httpx.Response(429, json={"retry_after": 0.01}))   # Discord's way
    await alerting.send_alert("Position ledger mismatch", "x")
    await alerting.flush_alerts(5)
    assert len(calls) == 2


async def test_a_refused_alert_is_not_retried(webhook):
    calls, responses, _ = webhook
    responses.append(httpx.Response(400, text="bad webhook"))
    assert await alerting._deliver("t", "body") is False and len(calls) == 1


async def test_a_server_error_is_retried_then_given_up(webhook):
    calls, responses, _ = webhook
    responses.extend(httpx.Response(503, headers={"Retry-After": "0.01"}) for _ in range(3))
    assert await alerting._deliver("t", "body") is False and len(calls) == alerting._ATTEMPTS


async def test_without_a_worker_an_alert_is_sent_directly(webhook):
    calls, _, _ = webhook
    await alerting.send_alert("from the supervisor", "x")
    assert len(calls) == 1


# --- The engine's dashboard pushes and live prices --------------------------------------------

@pytest.fixture
def engine():
    engine = TradingEngine(symbols=[], active_strategies=[])
    engine.is_running = True
    yield engine
    engine.is_running = False


async def test_a_dashboard_push_never_waits_and_drops_when_full(engine, monkeypatch):
    monkeypatch.setattr(engine, "_dashboard_queue", asyncio.Queue(maxsize=2))
    for i in range(5):
        await engine._post_internal("/api/internal/tick", {"i": i})
    assert engine._dashboard_queue.qsize() == 2


async def test_a_tick_only_notes_its_price_and_the_writer_saves_all_coins_at_once(engine, db_session, monkeypatch):
    import apps.worker.trading_engine as trading_engine
    monkeypatch.setattr(trading_engine, "_LIVE_PRICE_DB_WRITE_INTERVAL_SECONDS", 0.01)
    symbols = ("PUBTESTAUSDT", "PUBTESTBUSDT")
    for i, symbol in enumerate(symbols):
        await engine.handle_message({"stream": f"{symbol.lower()}@ticker",
                                     "data": {"s": symbol, "c": str(10 + i), "P": "1.0", "E": int(time.time() * 1000)}})
    assert engine._unwritten_live_prices == {"PUBTESTAUSDT": 10.0, "PUBTESTBUSDT": 11.0}

    writer = asyncio.create_task(engine._write_live_prices())
    try:
        for _ in range(200):
            rows = dict((await db_session.execute(text(
                "SELECT symbol, price FROM live_prices WHERE symbol = ANY(:s)"), {"s": list(symbols)})).fetchall())
            if len(rows) == 2:
                break
            await asyncio.sleep(0.01)
        assert rows == {"PUBTESTAUSDT": 10.0, "PUBTESTBUSDT": 11.0} and engine._unwritten_live_prices == {}
    finally:
        writer.cancel()
        await db_session.execute(text("DELETE FROM live_prices WHERE symbol = ANY(:s)"), {"s": list(symbols)})
        await db_session.commit()


async def test_the_publisher_sends_what_was_queued(engine):
    sent = []

    def handler(request: httpx.Request) -> httpx.Response:
        sent.append(request.url.path)
        return httpx.Response(200)

    engine._http_client = httpx.AsyncClient(base_url="http://api.test", transport=httpx.MockTransport(handler))
    await engine._post_internal("/api/internal/tick", {"symbol": "BTCUSDT"})
    await engine._post_internal("/api/internal/signal", {"symbol": "BTCUSDT"})
    publisher = asyncio.create_task(engine._publish_to_dashboard())
    await asyncio.wait_for(engine._dashboard_queue.join(), 2)
    publisher.cancel()
    await engine._http_client.aclose()
    assert sent == ["/api/internal/tick", "/api/internal/signal"]
