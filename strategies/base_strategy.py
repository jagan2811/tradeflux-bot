from abc import ABC, abstractmethod
from typing import Optional, List, TYPE_CHECKING

from core.models.events import MarketTick, CandleEvent, SignalEvent

if TYPE_CHECKING:
    from execution.oms.position_store import PositionStore


class BaseStrategy(ABC):
    """Abstract base class dictating the interface for all trading strategies."""

    def __init__(self, strategy_id: str, symbol: str, bot_id: int = 0):
        self.strategy_id = strategy_id
        self.symbol = symbol
        self.bot_id = bot_id       # maps this instance to a row in bot_status / ACTIVE_BOTS
        self.is_paused = False     # set by TradingEngine._poll_bot_commands()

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

    @abstractmethod
    async def on_tick(self, tick: MarketTick) -> Optional[SignalEvent]:
        """Process high-frequency tick data. Returns a SignalEvent if trade logic is met."""
        pass

    @abstractmethod
    async def process_candle(self, candle: CandleEvent) -> List[SignalEvent]:
        """Process aggregated candlestick data. Returns a list of SignalEvents."""
        pass