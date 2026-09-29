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

class ReduceOnlyRejectedError(ExecutionError):
    """
    Raised only when Binance has positively confirmed a reduce-only order
    was rejected because there is nothing of the expected side/size to
    reduce (error code -2022 "ReduceOnly Order is rejected"). For an exit
    order sized to exactly match what we believe is open, this is strong
    evidence our local position record is stale — the real position
    already closed by some means outside our own tracking (a missed fill,
    a manual action on the exchange, or a testnet account reset).
    Confirmed live: without distinguishing this from a generic
    ExecutionError, a stale position retried the identical rejected close
    order roughly every 75 seconds for 26+ minutes (20 attempts) against a
    position Binance had reported as flat the entire time. See
    OrderManager._reconcile_reduce_only_rejection, which still confirms
    the broker's real position before trusting this rather than closing
    on the error code alone.
    """
    pass

class EquityUnavailableError(RiskViolationError):
    """
    The account's real equity couldn't be read from the broker in live mode.
    Every limit that depends on equity (daily loss, position caps, sizing)
    must fail closed rather than guess from the local ledger, which is
    known to drift from the real balance by hundreds of dollars.
    """
    pass

class OrderRejectedError(ExecutionError):
    """
    Raised only when Binance has positively refused to accept a new order
    because the order itself fails a rule (quantity above the symbol's
    maximum, below its minimum notional, bad precision, insufficient
    margin...) -- the order never reached the book, so there is nothing to
    reconcile. Distinct from a generic ExecutionError, whose outcome is
    ambiguous and must be left for reconciliation. Confirmed live: an
    AIUSDT entry above MARKET_LOT_SIZE's maxQty (-4005) was left
    PENDING_NEW, expired by reconciliation a minute later, and re-sent by
    the strategy every minute -- 16 identical doomed orders in an hour.
    """
    pass

class OrderWouldTriggerImmediatelyError(OrderRejectedError):
    """
    Binance refused a stop/take-profit order because price is already past
    its trigger (-2021). For a protective order that means the level has
    already been crossed: a stop-loss's loss is already realised on paper, a
    take-profit's target already reached. The right response is to close at
    market, not to move the trigger further away and wait.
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