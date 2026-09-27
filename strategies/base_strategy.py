import asyncio
from abc import ABC, abstractmethod
from typing import Optional, List, TYPE_CHECKING

from core.models.events import MarketTick, CandleEvent, SignalEvent

if TYPE_CHECKING:
    from execution.oms.position_store import PositionStore


class BaseStrategy(ABC):
    """Abstract base class dictating the interface for all trading strategies."""

    # Whether TradingEngine should replay recent historical candles through
    # process_candle (signals discarded) when this strategy is loaded, so
    # its indicators are ready immediately. Only safe for strategies whose
    # process_candle is a pure function of candle history -- a strategy
    # that records "I just entered here" state while emitting a signal
    # would carry that phantom state into live trading.
    needs_warmup = True

    def __init__(self, strategy_id: str, symbol: str, bot_id: int = 0):
        self.strategy_id = strategy_id
        self.symbol = symbol
        self.bot_id = bot_id       # maps this instance to a row in bot_status / ACTIVE_BOTS
        self.is_paused = False     # set by TradingEngine._poll_bot_commands()
        # Close time of the newest candle fed to process_candle -- lets
        # FeatureEngine drop a live candle that warm-up already replayed.
        self.last_candle_ts = None

        # Read-only handle onto the OMS's position ledger, injected by
        # TradingEngine after construction (see its __init__). Strategies
        # must NEVER track their own "am I in a position" flag — that
        # caused the old phantom-position bug, where a strategy believed
        # it held a position after merely *emitting* a signal, even if the
        # order that followed was blocked, rejected, or timed out. The
        # only thing allowed to decide a position exists is a confirmed
        # fill, recorded by execution/oms/order_manager.py.
        self.position_store: Optional["PositionStore"] = None

    def is_flat(self) -> bool:
        """
        True if this bot currently holds no open position in this symbol.
        Backed by the OMS's confirmed-fill-only position ledger, not any
        local strategy state. Defaults to True (permissive) if no
        position_store has been wired in yet, e.g. in isolated unit tests.
        """
        if self.position_store is None:
            return True
        return self.position_store.is_flat(self.bot_id, self.symbol)

    async def warm_up(self, candles: List[CandleEvent]) -> None:
        """
        Seeds indicator history from past closed candles (oldest first)
        without trading on them. The default replays process_candle and
        discards its signals, yielding to the event loop between bars;
        strategies that only buffer OHLC history should override this with
        a plain buffer fill, since replaying runs the full indicator stack
        on every historical bar.
        """
        was_paused, self.is_paused = self.is_paused, False
        try:
            for candle in candles:
                await self.process_candle(candle)
                await asyncio.sleep(0)
        finally:
            self.is_paused = was_paused

    @abstractmethod
    async def on_tick(self, tick: MarketTick) -> Optional[SignalEvent]:
        """Process high-frequency tick data. Returns a SignalEvent if trade logic is met."""
        pass

    @abstractmethod
    async def process_candle(self, candle: CandleEvent) -> List[SignalEvent]:
        """Process aggregated candlestick data. Returns a list of SignalEvents."""
        pass