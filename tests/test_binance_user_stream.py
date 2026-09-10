"""
Unit tests for market_data/adapters/binance_user_stream.py's reconnect
logic -- no real network involved (websockets.connect and asyncio.sleep
are mocked). This is the exact file behind tonight's critical bug: an
18-minute network outage broke both the WS connection and the listenKey
keepalive loop together, and the pre-fix reconnect logic reused the
now-stale key, silently receiving no further fill events ever again.
"""
import asyncio

import pytest
import websockets

from market_data.adapters.binance_user_stream import BinanceUserStreamClient


class _FakeRestClient:
    def __init__(self):
        self.create_listen_key_calls = 0

    async def create_listen_key(self):
        self.create_listen_key_calls += 1
        return f"key-{self.create_listen_key_calls}"


class _ImmediatelyClosingWS:
    """Fake `async with websockets.connect(...) as ws` context manager whose
    first recv() always raises, forcing the retry branch every time."""
    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False

    async def recv(self):
        raise websockets.exceptions.ConnectionClosed(None, None)


async def test_reconnect_fetches_a_fresh_listen_key_every_attempt(monkeypatch):
    rest_client = _FakeRestClient()
    client = BinanceUserStreamClient(rest_client)
    client.is_running = True

    # No real network, no real sleeping between retries.
    monkeypatch.setattr(websockets, "connect", lambda *a, **k: _ImmediatelyClosingWS())
    real_sleep = asyncio.sleep
    call_count = {"n": 0}

    async def fast_sleep(_seconds):
        call_count["n"] += 1
        if call_count["n"] >= 3:
            client.is_running = False  # stop after a few reconnect attempts
        await real_sleep(0)

    monkeypatch.setattr(asyncio, "sleep", fast_sleep)

    await client._run()

    # One create_listen_key() call per connection attempt, not just once at
    # the start -- this is the actual fix: a stale key from before an
    # outage must never be reused on reconnect.
    assert rest_client.create_listen_key_calls >= 3


async def test_handle_message_ignores_non_order_events():
    client = BinanceUserStreamClient(_FakeRestClient())
    received = []
    client.set_execution_report_handler(lambda event: received.append(event))
    await client._handle_message({"e": "ACCOUNT_UPDATE", "a": {}})
    assert received == []


async def test_handle_message_parses_order_trade_update():
    client = BinanceUserStreamClient(_FakeRestClient())
    received = []

    async def handler(event):
        received.append(event)

    client.set_execution_report_handler(handler)
    await client._handle_message({
        "e": "ORDER_TRADE_UPDATE",
        "o": {
            "i": 12345, "c": "NXS_test123", "s": "BTCUSDT", "S": "BUY", "X": "FILLED",
            "z": "0.01", "ap": "50000.0", "n": "0.02", "N": "USDT",
        },
    })
    assert len(received) == 1
    event = received[0]
    assert event.client_order_id == "NXS_test123"
    assert event.symbol == "BTCUSDT"
    assert event.filled_quantity == 0.01
    assert event.average_price == 50000.0
    assert event.commission_paid == 0.02
    assert event.commission_asset == "USDT"
