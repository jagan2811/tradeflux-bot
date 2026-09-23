from pydantic import BaseModel, Field
from datetime import datetime
from typing import Optional

from core.models.enums import OrderSide, OrderStatus, OrderType
from core.time_utils import utcnow

class MarketTick(BaseModel):
    """Real-time top-of-book or last trade price update."""
    symbol: str
    price: float
    volume: Optional[float] = 0.0
    timestamp: datetime = Field(default_factory=utcnow)

class CandleEvent(BaseModel):
    """Aggregated OHLCV candlestick data."""
    symbol: str
    interval: str
    open: float
    high: float
    low: float
    close: float
    volume: float
    is_closed: bool
    timestamp: datetime

class SignalEvent(BaseModel):
    """Trade signal emitted by a strategy feature engine."""
    symbol: str
    strategy_id: str
    bot_id: int
    side: OrderSide
    order_type: OrderType = OrderType.MARKET
    confidence: float = Field(default=0.5, ge=0.0, le=1.0, description="AI/Model confidence score")
    suggested_quantity: Optional[float] = None
    suggested_price: Optional[float] = None
    # Optional explicit exit levels a strategy can dictate itself (e.g. a
    # grid strategy's "next grid line up") instead of the OMS's default of
    # computing them from the bot's stop_loss_pct/take_profit_pct config.
    # Most strategies leave these unset and get the percentage-based
    # brackets as before — see OrderManager._place_exit_brackets.
    take_profit_price: Optional[float] = None
    stop_loss_price: Optional[float] = None
    # True means take_profit_price/stop_loss_price above are a PERCENTAGE
    # move away from suggested_price that the strategy intends to survive
    # entry slippage -- OrderManager._place_exit_brackets re-derives them
    # as the same percentage move applied to the position's REAL
    # avg_entry_price once the fill is known, rather than using these
    # absolute prices verbatim. False (the default -- every strategy
    # except GoalHunterStrategy) means the opposite: these are meant as
    # absolute market levels (a grid line, a Bollinger band, a VWAP
    # level) that should NOT shift just because the fill slipped from
    # suggested_price, and are used exactly as given.
    #
    # Added after a confirmed live incident: GoalHunterStrategy computed
    # a "+0.58% take-profit" from its signal's close price, but the real
    # MARKET entry filled 4.1% higher (a genuine, if unusual, testnet
    # slippage gap) -- so the take-profit ended up BELOW the real entry
    # price, was immediately in-the-money for the exit side, and executed
    # within 2 seconds for a $22.55 loss on what was sized as a 10%-target
    # winning trade. See ORDER_LIFECYCLE_AUDIT.md-class findings.
    recompute_exits_after_fill: bool = False
    timestamp: datetime = Field(default_factory=utcnow)

class ExecutionReportEvent(BaseModel):
    """Callback payload from the broker confirming order state changes."""
    order_id: str
    client_order_id: str
    symbol: str
    side: OrderSide
    status: OrderStatus
    filled_quantity: float
    average_price: float
    commission_paid: float = 0.0
    commission_asset: Optional[str] = None
    # This specific trade's quantity/price (Binance's "l"/"L" on
    # ORDER_TRADE_UPDATE) -- distinct from filled_quantity/average_price,
    # which are CUMULATIVE across the whole order's life. Needed to book
    # the correct incremental PnL for a PARTIALLY_FILLED event without
    # double-counting earlier partial fills of the same order. None when
    # the source can't supply it (paper broker, or a reconciliation event
    # built from a plain order-status query) -- see
    # OrderManager._handle_exit_partial_fill's fallback for that case.
    last_filled_quantity: Optional[float] = None
    last_filled_price: Optional[float] = None
    timestamp: datetime = Field(default_factory=utcnow)

class BotCommandEvent(BaseModel):
    """Internal system event for starting, stopping, or updating a bot."""
    bot_id: int
    command: str  # e.g., "START", "PAUSE", "STOP", "UPDATE_CONFIG"
    payload: Optional[dict] = None
    timestamp: datetime = Field(default_factory=utcnow)