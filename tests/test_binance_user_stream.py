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

from market_data.adapters.binance_user_stream import (
    BinanceUserStreamClient,
    _PING_INTERVAL_SECONDS,
    _PING_TIMEOUT_SECONDS,
    _ALERT_AFTER_CONSECUTIVE_FAILURES,
)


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


async def test_run_passes_ping_interval_and_timeout_not_none(monkeypatch):
    """
    The fix: re-enable the websockets library's own ping/pong liveness
    check instead of ping_interval=None -- this is the CRITICAL stream
    (fill confirmations), where a socket that looks connected but has
    gone silent for any reason other than a stale listenKey (already
    fixed by fetching a fresh key every reconnect) previously had no
    detection mechanism at all.
    """
    rest_client = _FakeRestClient()
    client = BinanceUserStreamClient(rest_client)
    client.is_running = True
    captured_kwargs = {}

    def fake_connect(url, **kwargs):
        captured_kwargs.update(kwargs)
        client.is_running = False
        return _ImmediatelyClosingWS()

    monkeypatch.setattr(websockets, "connect", fake_connect)

    async def fast_sleep(_seconds):
        pass

    monkeypatch.setattr(asyncio, "sleep", fast_sleep)

    await client._run()

    assert captured_kwargs.get("ping_interval") == _PING_INTERVAL_SECONDS
    assert captured_kwargs.get("ping_timeout") == _PING_TIMEOUT_SECONDS
    assert captured_kwargs.get("ping_interval") is not None


async def test_sends_alert_after_sustained_reconnect_failures(monkeypatch):
    rest_client = _FakeRestClient()
    client = BinanceUserStreamClient(rest_client)
    client.is_running = True

    monkeypatch.setattr(websockets, "connect", lambda *a, **k: _ImmediatelyClosingWS())

    alerts = []

    async def fake_send_alert(title, message, level="critical"):
        alerts.append((title, message))

    monkeypatch.setattr("market_data.adapters.binance_user_stream.send_alert", fake_send_alert)

    call_count = {"n": 0}

    async def fast_sleep(_seconds):
        call_count["n"] += 1
        if call_count["n"] >= _ALERT_AFTER_CONSECUTIVE_FAILURES:
            client.is_running = False

    monkeypatch.setattr(asyncio, "sleep", fast_sleep)

    await client._run()

    assert len(alerts) == 1
    assert "Fills May Be Missed" in alerts[0][0]


async def test_does_not_alert_before_the_failure_threshold(monkeypatch):
    rest_client = _FakeRestClient()
    client = BinanceUserStreamClient(rest_client)
    client.is_running = True

    monkeypatch.setattr(websockets, "connect", lambda *a, **k: _ImmediatelyClosingWS())

    alerts = []

    async def fake_send_alert(title, message, level="critical"):
        alerts.append((title, message))

    monkeypatch.setattr("market_data.adapters.binance_user_stream.send_alert", fake_send_alert)

    call_count = {"n": 0}

    async def fast_sleep(_seconds):
        call_count["n"] += 1
        if call_count["n"] >= _ALERT_AFTER_CONSECUTIVE_FAILURES - 1:
            client.is_running = False

    monkeypatch.setattr(asyncio, "sleep", fast_sleep)

    await client._run()

    assert alerts == []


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
    await client.drain()        # applied by the coin's worker, not inline
    assert len(received) == 1
    event = received[0]
    assert event.client_order_id == "NXS_test123"
    assert event.symbol == "BTCUSDT"
    assert event.filled_quantity == 0.01
    assert event.average_price == 50000.0
    assert event.commission_paid == 0.02
    assert event.commission_asset == "USDT"


# --- Fills are queued per coin, never applied on the socket's reader (#1/#2 in
# SAFETY_AUDIT_2026-10-02_REVISED.md), and anything missed is reconciled. ---------

import json

import market_data.adapters.binance_user_stream as user_stream_module
from core.exceptions import ExecutionError


def _order_update(client_order_id, symbol="BTCUSDT", status="FILLED"):
    return {"e": "ORDER_TRADE_UPDATE", "o": {
        "i": 1, "c": client_order_id, "s": symbol, "S": "SELL", "X": status, "z": "1", "ap": "100",
    }}


class _ScriptedWS:
    """A socket that delivers `messages`, then closes (running `on_closed` first)."""
    def __init__(self, messages, on_closed=lambda: None):
        self.messages = list(messages)
        self.on_closed = on_closed
        self.closed = False

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False

    async def recv(self):
        if self.messages:
            return json.dumps(self.messages.pop(0))
        self.on_closed()
        raise websockets.exceptions.ConnectionClosed(None, None)

    async def close(self):
        self.closed = True


def _no_waiting(monkeypatch):
    real_sleep = asyncio.sleep

    async def fast_sleep(_seconds):
        await real_sleep(0)

    monkeypatch.setattr(asyncio, "sleep", fast_sleep)


def _recording_resyncs(client):
    resyncs = []

    async def resync(reason):
        resyncs.append(reason)

    client.set_resync_handler(resync)
    return resyncs


async def _settled(client):
    await client.drain()
    if client._background_tasks:
        await asyncio.gather(*list(client._background_tasks))


async def test_a_fill_that_fails_to_apply_neither_drops_the_socket_nor_later_fills(monkeypatch):
    _no_waiting(monkeypatch)
    client = BinanceUserStreamClient(_FakeRestClient())
    client.is_running = True
    attempts, applied = [], []

    async def handler(event):
        attempts.append(event.client_order_id)
        if event.client_order_id == "bad":
            raise RuntimeError("database unreachable")
        applied.append(event.client_order_id)

    client.set_execution_report_handler(handler)
    resyncs = _recording_resyncs(client)
    connects = []

    def connect(url, **kwargs):
        connects.append(url)
        return _ScriptedWS([_order_update("bad"), _order_update("good")],
                           on_closed=lambda: setattr(client, "is_running", False))

    monkeypatch.setattr(websockets, "connect", connect)
    await client._run()
    await _settled(client)

    assert len(connects) == 1, "the socket stayed up through the failure"
    assert applied == ["good"]
    assert attempts.count("bad") == user_stream_module._HANDLER_ATTEMPTS
    assert resyncs == ["a BTCUSDT execution report couldn't be applied"]


async def test_a_slow_coin_does_not_hold_up_another():
    client = BinanceUserStreamClient(_FakeRestClient())
    gate = asyncio.Event()
    applied = []

    async def handler(event):
        if event.symbol == "BTCUSDT":
            await gate.wait()           # e.g. placing a new position's take-profit
        applied.append(event.client_order_id)

    client.set_execution_report_handler(handler)
    await client._handle_message(_order_update("btc-1", "BTCUSDT"))
    await client._handle_message(_order_update("eth-1", "ETHUSDT"))
    await asyncio.wait_for(client._queues["ETHUSDT"].join(), timeout=1)
    assert applied == ["eth-1"]

    gate.set()
    await client.drain()
    assert applied == ["eth-1", "btc-1"]


async def test_one_coins_events_are_applied_in_the_order_they_arrived():
    client = BinanceUserStreamClient(_FakeRestClient())
    applied = []

    async def handler(event):
        if event.client_order_id == "first":
            await asyncio.sleep(0.05)
        applied.append(event.client_order_id)

    client.set_execution_report_handler(handler)
    await client._handle_message(_order_update("first", status="PARTIALLY_FILLED"))
    await client._handle_message(_order_update("second"))
    await client.drain()
    assert applied == ["first", "second"]


async def test_a_reconnect_asks_for_a_resync_but_the_first_connect_does_not(monkeypatch):
    _no_waiting(monkeypatch)
    client = BinanceUserStreamClient(_FakeRestClient())
    client.is_running = True
    resyncs = _recording_resyncs(client)
    connects = []

    def connect(url, **kwargs):
        connects.append(url)
        stop = (lambda: setattr(client, "is_running", False)) if len(connects) == 2 else (lambda: None)
        return _ScriptedWS([], on_closed=stop)

    monkeypatch.setattr(websockets, "connect", connect)
    await client._run()
    await _settled(client)

    assert len(connects) == 2
    assert resyncs == ["the fill stream reconnected"]


async def test_listen_key_expired_reconnects_with_a_new_key_and_alerts(monkeypatch):
    _no_waiting(monkeypatch)
    rest_client = _FakeRestClient()
    client = BinanceUserStreamClient(rest_client)
    client.is_running = True
    resyncs = _recording_resyncs(client)
    alerts = []

    async def fake_send_alert(title, message, level="critical"):
        alerts.append(title)

    monkeypatch.setattr("market_data.adapters.binance_user_stream.send_alert", fake_send_alert)
    sockets = [
        _ScriptedWS([{"e": "listenKeyExpired", "E": 1}]),
        _ScriptedWS([], on_closed=lambda: setattr(client, "is_running", False)),
    ]
    urls = []

    def connect(url, **kwargs):
        urls.append(url)
        return sockets.pop(0)

    monkeypatch.setattr(websockets, "connect", connect)
    await client._run()
    await _settled(client)

    assert [url.rsplit("/", 1)[1] for url in urls] == ["key-1", "key-2"]
    assert alerts == ["Fill stream's key expired -- reconnecting"]
    assert resyncs == ["the fill stream reconnected"]
    assert client.connected is False


async def test_a_failed_keepalive_retries_soon_and_a_vanished_key_forces_a_reconnect(monkeypatch):
    class _Rest:
        async def keepalive_listen_key(self):
            raise ExecutionError('API HTTP Error: {"code":-1125,"msg":"This listenKey does not exist."}')

    client = BinanceUserStreamClient(_Rest())
    client.is_running = True
    client.connected = True
    client._ws = _ScriptedWS([])
    waits = []

    async def recording_sleep(seconds):
        waits.append(seconds)
        if len(waits) == 2:
            client.is_running = False

    monkeypatch.setattr(asyncio, "sleep", recording_sleep)
    await client._keepalive_loop()

    assert waits == [user_stream_module._LISTEN_KEY_KEEPALIVE_INTERVAL_SECONDS, user_stream_module._KEEPALIVE_RETRY_SECONDS]
    assert client._ws.closed and client.connected is False
