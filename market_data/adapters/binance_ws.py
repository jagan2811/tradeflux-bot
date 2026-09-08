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

    async def connect(self, on_message_callback: Callable[[dict], Awaitable[None]]):
        url = self._build_stream_url()
        self.is_running = True
        
        while self.is_running:
            try:
                # Set ping_interval=None so we don't ping Binance. 
                # The websockets library will still automatically answer pings sent BY Binance.
                async with websockets.connect(url, ping_interval=None) as ws:
                    logger.info(f"Connected to Binance WS: {url}")
                    while self.is_running:
                        msg = await ws.recv()
                        data = json.loads(msg)
                        await on_message_callback(data)
            except websockets.exceptions.ConnectionClosed as e:
                logger.warning(f"WebSocket closed: {e}. Reconnecting in 5s...")
                await asyncio.sleep(5)
            except Exception as e:
                logger.error(f"Unexpected WebSocket error: {e}. Reconnecting in 5s...")
                await asyncio.sleep(5)

    def stop(self):
        logger.info("Stopping Binance WebSocket Adapter...")
        self.is_running = False