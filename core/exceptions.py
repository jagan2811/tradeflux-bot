class TradingBotException(Exception):
    """Base exception for all custom errors within the Quant Nexus trading engine."""
    pass

class RiskViolationError(TradingBotException):
    """Raised when trade signals breach hard risk constraints (e.g., max drawdown, position limits)."""
    pass

class ExecutionError(TradingBotException):
    """Raised when order routing or broker API interactions fail."""
    pass

class OrderNotFoundError(ExecutionError):
    """
    Raised only when Binance has positively confirmed an order does not
    exist (error code -2013 "Order does not exist" / -2011 "Unknown order
    sent"), as opposed to a request that merely failed to get an answer
    (rate-limited, network error, unexpected server error). That
    distinction matters: callers like OrderManager.resolve_stale_orders()
    treat this specifically as evidence an order is gone, while any other
    ExecutionError just means "couldn't check this cycle, try again" and
    must never be treated as if the order were confirmed missing.
    """
    pass

class DataQualityError(TradingBotException):
    """Raised when incoming market data is malformed, missing, or exhibits severe timestamp drift."""
    pass

class ConfigurationError(TradingBotException):
    """Raised during startup if required environment variables or API keys are missing/invalid."""
    pass

class ExchangeConnectionError(TradingBotException):
    """Raised when WebSocket or REST connections to the exchange drop unexpectedly or fail to connect."""
    pass