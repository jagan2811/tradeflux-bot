import asyncio
import json
import websockets
from typing import Callable, Awaitable, Any, Optional

from core.logging import setup_logger
from core.config.settings import settings
from core.alerting import send_alert
from market_data.adapters.exchange_interface import WebSocketAdapter

logger = setup_logger("BinanceWS")

# Detects a half-open connection (TCP dead but no clean close frame ever
# arrives, so ws.recv() would otherwise hang indefinitely) without
# touching the ws.recv() loop itself. A prior attempt to add a read
# timeout by wrapping recv() in asyncio.wait_for (see update_symbols's
# docstring below) left the connection's implicit close() hanging
# afterward for reasons that didn't reproduce in isolation -- abandoned.
# Re-enabling the websockets library's OWN ping/pong liveness check
# (previously disabled via ping_interval=None, to avoid this client
# pinging Binance) achieves the same goal through a well-tested path
# instead: if no pong arrives within ping_timeout of a ping being sent,
# the library itself raises ConnectionClosed, which the existing except
# clause in connect() below already handles by reconnecting.
_PING_INTERVAL_SECONDS = 20
_PING_TIMEOUT_SECONDS = 20

# After this many consecutive failed connection attempts (~5s apart), and
# every _ALERT_AFTER_CONSECUTIVE_FAILURES more after that, send an alert --
# previously a reconnect loop could run for hours with nothing but a
# WARNING/ERROR log line, invisible unless someone was actively watching logs.
_ALERT_AFTER_CONSECUTIVE_FAILURES = 5


class BinanceWebSocketAdapter(WebSocketAdapter):
    """Binance-specific WebSocket implementation handling tickers and klines."""

    def __init__(self, symbols: list[str], channels: list[str] = ["ticker", "kline_1m"]):
        self.symbols = [s.lower() for s in symbols]
        self.channels = channels
        self.base_url = settings.binance_market_ws_base
        self.is_running = False
        self._symbols_changed = False
        self._consecutive_failures = 0
        self._connections = 0
        # Awaited on every connection after the first, before any message is
        # read: candles that closed while the socket was down are never
        # delivered (Binance doesn't replay a stream), so the engine starts
        # filling them in from REST (TradingEngine._on_market_data_reconnected).
        # It must return within seconds: while it runs nothing reads the
        # socket, so Binance's pings go unanswered and the connection drops
        # after ~40 s (_PING_INTERVAL_SECONDS + _PING_TIMEOUT_SECONDS).
        self.on_reconnected: Optional[Callable[[], Awaitable[None]]] = None

    def _build_stream_url(self) -> str:
        """
        Uses Binance's *combined* stream endpoint (/stream?streams=...),
        not the raw single-stream endpoint (/ws/...). Both accept multiple
        slash-separated stream names and both connect successfully, but
        only the combined endpoint wraps each message as
        {"stream": "<name>", "data": {...}} — which is the shape
        TradingEngine.handle_message() expects (`msg.get("stream")` /
        `msg.get("data")`). The raw /ws/ endpoint sends each payload
        unwrapped at the top level, so `data` was always `{}` and every
        tick/candle was silently dropped before ever reaching a strategy.
        """
        streams = []
        for symbol in self.symbols:
            for channel in self.channels:
                streams.append(f"{symbol}@{channel}")
        base = self.base_url.rsplit("/ws", 1)[0]
        return f"{base}/stream?streams={'/'.join(streams)}"

    def update_symbols(self, symbols: list[str]) -> None:
        """
        Replaces the subscribed symbol list; connect() notices the change
        right after it next finishes processing a message and reconnects
        with the new combined-stream URL. Used to add a user-requested
        watchlist symbol at runtime — see
        TradingEngine._poll_custom_watchlist().

        Deliberately does NOT try to interrupt an in-flight `await
        ws.recv()` — two attempts at that (asyncio.wait_for() timeout
        polling, and racing recv() against an asyncio.Event via
        asyncio.wait()) both got the *cancellation* to happen correctly,
        but left the `async with websockets.connect(...)` block's
        implicit close() hanging afterwards, for reasons that didn't
        repro in isolation. Checking the flag between messages instead
        needs no cancellation at all, reuses the plain `await ws.recv()`
        loop this adapter already ran reliably before this feature
        existed, and costs at most the gap until the next message — for
        a ticker/kline stream, at most a couple of seconds in practice.
        """
        new_symbols = [s.lower() for s in symbols]
        if new_symbols == self.symbols:
            return
        self.symbols = new_symbols
        self._symbols_changed = True
        logger.info(f"Watchlist changed — will reconnect with symbols: {self.symbols}")

    async def connect(self, on_message_callback: Callable[[dict], Awaitable[None]]):
        self.is_running = True

        while self.is_running:
            url = self._build_stream_url()
            self._symbols_changed = False
            try:
                async with websockets.connect(
                    url, ping_interval=_PING_INTERVAL_SECONDS, ping_timeout=_PING_TIMEOUT_SECONDS
                ) as ws:
                    logger.info(f"Connected to Binance WS: {url}")
                    self._connections += 1
                    if self._connections > 1 and self.on_reconnected is not None:
                        try:
                            await self.on_reconnected()
                        except Exception as e:
                            logger.error(f"Filling in candles missed during the reconnect failed: {e}")
                    while self.is_running:
                        msg = await ws.recv()
                        self._consecutive_failures = 0
                        data = json.loads(msg)
                        await on_message_callback(data)
                        if self._symbols_changed:
                            logger.info("Reconnecting now to pick up the updated watchlist...")
                            break
            except websockets.exceptions.ConnectionClosed as e:
                self._consecutive_failures += 1
                logger.warning(
                    f"WebSocket closed: {e}. Reconnecting in 5s... "
                    f"(consecutive failures: {self._consecutive_failures})"
                )
                await self._maybe_alert_sustained_outage()
                await asyncio.sleep(5)
            except Exception as e:
                self._consecutive_failures += 1
                logger.error(
                    f"Unexpected WebSocket error: {e}. Reconnecting in 5s... "
                    f"(consecutive failures: {self._consecutive_failures})"
                )
                await self._maybe_alert_sustained_outage()
                await asyncio.sleep(5)

    async def _maybe_alert_sustained_outage(self) -> None:
        n = self._consecutive_failures
        if n == _ALERT_AFTER_CONSECUTIVE_FAILURES or (
            n > _ALERT_AFTER_CONSECUTIVE_FAILURES and n % _ALERT_AFTER_CONSECUTIVE_FAILURES == 0
        ):
            await send_alert(
                "Market Data WebSocket Reconnect Loop",
                f"Binance market-data WS has failed to stay connected for {n} consecutive "
                f"attempts (~{n * 5}s). Prices may be stale until this recovers.",
            )

    def stop(self):
        logger.info("Stopping Binance WebSocket Adapter...")
        self.is_running = False
