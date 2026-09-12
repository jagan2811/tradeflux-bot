from sqlalchemy import Column, String, Float, DateTime, Integer, Enum as SQLEnum
from datetime import datetime

from database.models.orm_base import Base
from core.models.enums import OrderSide, OrderStatus, OrderType

class OrderExecution(Base):
    """SQLAlchemy model for tracking order lifecycle and trade executions."""
    __tablename__ = "order_executions"

    id = Column(Integer, primary_key=True, autoincrement=True)

    # Internal idempotency key
    client_order_id = Column(String(50), unique=True, index=True, nullable=False)

    # Exchange-provided identifier (nullable until confirmed by broker)
    exchange_order_id = Column(String(50), index=True)

    bot_id = Column(Integer, index=True, nullable=True)
    strategy_id = Column(String(50), index=True, nullable=True)

    symbol = Column(String(20), index=True, nullable=False)
    side = Column(SQLEnum(OrderSide), nullable=False)
    order_type = Column(SQLEnum(OrderType), nullable=False)
    status = Column(SQLEnum(OrderStatus), nullable=False, default=OrderStatus.PENDING_NEW)

    # Non-null when the OMS could not confirm the outcome of this order
    # (e.g. a broker timeout) and it needs reconciliation / manual review
    # before being trusted. Set by execution/oms/order_manager.py.
    review_reason = Column(String(255), nullable=True)

    price = Column(Float, nullable=False)
    quantity = Column(Float, nullable=False)
    filled_quantity = Column(Float, default=0.0)
    avg_fill_price = Column(Float, nullable=True)

    commission_paid = Column(Float, default=0.0)
    commission_asset = Column(String(10), nullable=True)

    # Links a FILLED entry order to the position it opened, and a FILLED
    # exit order (TP/SL/reversal) to the position it closed.
    position_id = Column(Integer, index=True, nullable=True)

    # A strategy's own explicit exit levels (e.g. a grid strategy's "next
    # grid line up"), carried from SignalEvent through to fill time so
    # they survive a restart between order submission and confirmation.
    # NULL means "use the bot's stop_loss_pct/take_profit_pct config" —
    # see OrderManager._place_exit_brackets.
    override_take_profit_price = Column(Float, nullable=True)
    override_stop_loss_price = Column(Float, nullable=True)

    # Populated on REJECTED/EXPIRED so the reason survives for debugging.
    rejection_reason = Column(String(255), nullable=True)

    # Consecutive genuine "confirmed not found" (OrderNotFoundError)
    # results from resolve_stale_orders() -- see
    # OrderManager._DEAD_CHECK_THRESHOLD. This is a small grace period
    # against a rare eventual-consistency lag, not the primary defense
    # against misreading a transient failure as "gone" -- that distinction
    # is enforced upstream, in binance_rest.py's error classification
    # (a rate-limited or otherwise-failed lookup raises rather than
    # returning "not found", so it never reaches this counter at all).
    dead_check_count = Column(Integer, nullable=False, default=0)

    # Set only when resolve_stale_orders() *positively confirms* this
    # order is still resting on the broker (not on a miss, and not just
    # because it was checked -- see get_orders_needing_reconciliation).
    # NULL means "never yet confirmed" (fresh, or mid-miss-streak), which
    # keeps it eligible for the tight RECONCILE_INTERVAL_SECONDS cadence
    # until resolved one way or the other. Once confirmed, reconciliation
    # backs off to RECONCILE_RECHECK_INTERVAL_SECONDS instead of
    # re-verifying an already-known-healthy resting bracket every single
    # cycle for its entire lifetime (hours) -- that unbounded polling of
    # orders nothing was wrong with was itself the main source of the API
    # load that occasionally triggered rate-limiting in the first place.
    last_checked_at = Column(DateTime, nullable=True)

    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)