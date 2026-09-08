from abc import ABC, abstractmethod
from typing import Optional, List

from core.models.events import MarketTick, CandleEvent, SignalEvent


class BaseStrategy(ABC):
    """Abstract base class dictating the interface for all trading strategies."""

    def __init__(self, strategy_id: str, symbol: str, bot_id: int = 0):
        self.strategy_id = strategy_id
        self.symbol = symbol
        self.bot_id = bot_id       # maps this instance to a row in bot_status / ACTIVE_BOTS
        self.is_paused = False     # set by TradingEngine._poll_bot_commands()

    @abstractmethod
    async def on_tick(self, tick: MarketTick) -> Optional[SignalEvent]:
        """Process high-frequency tick data. Returns a SignalEvent if trade logic is met."""
        pass

    @abstractmethod
    async def process_candle(self, candle: CandleEvent) -> List[SignalEvent]:
        """Process aggregated candlestick data. Returns a list of SignalEvents."""
        pass