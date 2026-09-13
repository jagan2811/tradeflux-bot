"""
Unit tests for market_data/adapters/binance_ws.py -- no real network
involved (websockets.connect and asyncio.sleep are mocked). Covers the
ping/pong liveness fix (re-enabling the library's own ping_interval/
ping_timeout instead of a fragile ws.recv()-wrapping timeout -- see the
module's own docstring for why that alternative approach was tried and
abandoned elsewhere in this codebase) and the sustained-outage alerting
this adapter previously had none of.
"""
import asyncio

import pytest
import websockets

from market_data.adapters.binance_ws import (
    BinanceWebSocketAdapter,
    _PING_INTERVAL_SECONDS,
    _PING_TIMEOUT_SECONDS,
    _ALERT_AFTER_CONSECUTIVE_FAILURES,
)


class _ImmediatelyClosingWS:
    """Fake `async with websockets.connect(...) as ws` whose recv() always
    raises, forcing the reconnect branch every time."""
    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False

    async def recv(self):
        raise websockets.exceptions.ConnectionClosed(None, None)


class _OneMessageThenCloseWS:
    """Delivers exactly one message, then closes -- lets a test observe
    the failure counter resetting on a successful message."""
    def __init__(self, messages):
        self._messages = list(messages)

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False

    async def recv(self):
        if self._messages:
            return self._messages.pop(0)
        raise websockets.exceptions.ConnectionClosed(None, None)


async def test_connect_passes_ping_interval_and_timeout_not_none(monkeypatch):
    """
    The fix: re-enable the websockets library's own ping/pong liveness
    check instead of ping_interval=None, so a half-open connection (dead
    socket, no clean close frame) is detected and reconnected rather than
    hanging ws.recv() forever.
    """
    adapter = BinanceWebSocketAdapter(symbols=["BTCUSDT"])
    adapter.is_running = True
    captured_kwargs = {}

    def fake_connect(url, **kwargs):
        captured_kwargs.update(kwargs)
        adapter.is_running = False  # stop after this one attempt
        return _ImmediatelyClosingWS()

    monkeypatch.setattr(websockets, "connect", fake_connect)

    async def fast_sleep(_seconds):
        pass

    monkeypatch.setattr(asyncio, "sleep", fast_sleep)

    await adapter.connect(lambda data: None)

    assert captured_kwargs.get("ping_interval") == _PING_INTERVAL_SECONDS
    assert captured_kwargs.get("ping_timeout") == _PING_TIMEOUT_SECONDS
    assert captured_kwargs.get("ping_interval") is not None, (
        "ping_interval=None (the old behavior) disables the library's own "
        "liveness probing entirely -- must not regress to that"
    )


async def test_reconnects_on_connection_closed(monkeypatch):
    adapter = BinanceWebSocketAdapter(symbols=["BTCUSDT"])
    adapter.is_running = True

    monkeypatch.setattr(websockets, "connect", lambda *a, **k: _ImmediatelyClosingWS())

    attempt_count = {"n": 0}

    async def fast_sleep(_seconds):
        attempt_count["n"] += 1
        if attempt_count["n"] >= 5:
            adapter.is_running = False

    monkeypatch.setattr(asyncio, "sleep", fast_sleep)

    await adapter.connect(lambda data: None)

    assert attempt_count["n"] >= 5


async def test_consecutive_failure_counter_resets_on_a_successful_message(monkeypatch):
    adapter = BinanceWebSocketAdapter(symbols=["BTCUSDT"])
    adapter.is_running = True
    received = []

    connections = [
        _OneMessageThenCloseWS(['{"stream": "btcusdt@ticker", "data": {}}']),
        _ImmediatelyClosingWS(),
    ]

    def fake_connect(url, **kwargs):
        return connections.pop(0) if connections else _ImmediatelyClosingWS()

    monkeypatch.setattr(websockets, "connect", fake_connect)

    async def on_message(data):
        received.append(data)

    call_count = {"n": 0}

    async def fast_sleep(_seconds):
        call_count["n"] += 1
        # First failure happens right after the one successful message,
        # so the counter should be back at 1, not accumulating from before.
        if call_count["n"] == 1:
            assert adapter._consecutive_failures == 1
        adapter.is_running = False

    monkeypatch.setattr(asyncio, "sleep", fast_sleep)

    await adapter.connect(on_message)

    assert len(received) == 1


async def test_sends_alert_after_sustained_reconnect_failures(monkeypatch):
    adapter = BinanceWebSocketAdapter(symbols=["BTCUSDT"])
    adapter.is_running = True

    monkeypatch.setattr(websockets, "connect", lambda *a, **k: _ImmediatelyClosingWS())

    alerts = []

    async def fake_send_alert(title, message, level="critical"):
        alerts.append((title, message))

    monkeypatch.setattr("market_data.adapters.binance_ws.send_alert", fake_send_alert)

    call_count = {"n": 0}

    async def fast_sleep(_seconds):
        call_count["n"] += 1
        if call_count["n"] >= _ALERT_AFTER_CONSECUTIVE_FAILURES:
            adapter.is_running = False

    monkeypatch.setattr(asyncio, "sleep", fast_sleep)

    await adapter.connect(lambda data: None)

    assert len(alerts) == 1, f"expected exactly one alert at the threshold, got {alerts}"
    assert "Reconnect Loop" in alerts[0][0]


async def test_does_not_alert_before_the_failure_threshold(monkeypatch):
    adapter = BinanceWebSocketAdapter(symbols=["BTCUSDT"])
    adapter.is_running = True

    monkeypatch.setattr(websockets, "connect", lambda *a, **k: _ImmediatelyClosingWS())

    alerts = []

    async def fake_send_alert(title, message, level="critical"):
        alerts.append((title, message))

    monkeypatch.setattr("market_data.adapters.binance_ws.send_alert", fake_send_alert)

    call_count = {"n": 0}

    async def fast_sleep(_seconds):
        call_count["n"] += 1
        if call_count["n"] >= _ALERT_AFTER_CONSECUTIVE_FAILURES - 1:
            adapter.is_running = False

    monkeypatch.setattr(asyncio, "sleep", fast_sleep)

    await adapter.connect(lambda data: None)

    assert alerts == []
