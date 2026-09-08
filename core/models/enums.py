from enum import Enum

class OrderSide(str, Enum):
    """Direction of the order."""
    BUY = "BUY"
    SELL = "SELL"

class OrderType(str, Enum):
    """Types of execution supported by the broker."""
    LIMIT = "LIMIT"
    MARKET = "MARKET"
    STOP_MARKET = "STOP_MARKET"
    TAKE_PROFIT_MARKET = "TAKE_PROFIT_MARKET"

class OrderStatus(str, Enum):
    """Lifecycle states of an order within the OMS and Exchange."""
    NEW = "NEW"
    PARTIALLY_FILLED = "PARTIALLY_FILLED"
    FILLED = "FILLED"
    CANCELED = "CANCELED"
    REJECTED = "REJECTED"
    EXPIRED = "EXPIRED"

class PositionSide(str, Enum):
    """Used for Hedged mode in Futures."""
    LONG = "LONG"
    SHORT = "SHORT"
    BOTH = "BOTH"  # One-way mode

class TimeInForce(str, Enum):
    """Execution timeframe constraints."""
    GTC = "GTC"  # Good Till Canceled
    IOC = "IOC"  # Immediate Or Cancel
    FOK = "FOK"  # Fill Or Kill

class BotStatus(str, Enum):
    """Operational states for automated trading strategies."""
    RUNNING = "RUNNING"
    PAUSED = "PAUSED"
    STOPPED = "STOPPED"
    ERROR = "ERROR"