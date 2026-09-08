class TradingBotException(Exception):
    """Base exception for all custom errors within the Quant Nexus trading engine."""
    pass

class RiskViolationError(TradingBotException):
    """Raised when trade signals breach hard risk constraints (e.g., max drawdown, position limits)."""
    pass

class ExecutionError(TradingBotException):
    """Raised when order routing or broker API interactions fail."""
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