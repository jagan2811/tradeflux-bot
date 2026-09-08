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
        streams = []
        for symbol in self.symbols:
            for channel in self.channels:
                streams.append(f"{symbol}@{channel}")
        return f"{self.base_url}/{'/'.join(streams)}"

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