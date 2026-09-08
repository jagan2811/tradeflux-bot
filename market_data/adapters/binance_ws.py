import asyncio
import json
import websockets
from typing import Callable, Awaitable, Any

from core.logging import setup_logger
from core.config.settings import settings
from market_data.adapters.exchange_interface import WebSocketAdapter

logger = setup_logger("BinanceWS")

class BinanceWebSocketAdapter(WebSocketAdapter):
    """Binance-specific WebSocket implementation handling tickers and klines."""

    def __init__(self, symbols: list[str], channels: list[str] = ["ticker", "kline_1m"]):
        self.symbols = [s.lower() for s in symbols]
        self.channels = channels
        self.base_url = settings.binance_ws_base
        self.is_running = False
        self._symbols_changed = False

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
                # Set ping_interval=None so we don't ping Binance.
                # The websockets library will still automatically answer pings sent BY Binance.
                async with websockets.connect(url, ping_interval=None) as ws:
                    logger.info(f"Connected to Binance WS: {url}")
                    while self.is_running:
                        msg = await ws.recv()
                        data = json.loads(msg)
                        await on_message_callback(data)
                        if self._symbols_changed:
                            logger.info("Reconnecting now to pick up the updated watchlist...")
                            break
            except websockets.exceptions.ConnectionClosed as e:
                logger.warning(f"WebSocket closed: {e}. Reconnecting in 5s...")
                await asyncio.sleep(5)
            except Exception as e:
                logger.error(f"Unexpected WebSocket error: {e}. Reconnecting in 5s...")
                await asyncio.sleep(5)

    def stop(self):
        logger.info("Stopping Binance WebSocket Adapter...")
        self.is_running = False
