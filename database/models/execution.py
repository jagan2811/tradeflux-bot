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

    # Consecutive "broker has no record of this order" results from
    # resolve_stale_orders() -- see OrderManager._DEAD_CHECK_THRESHOLD.
    # Binance's algo order book (where STOP_MARKET/TAKE_PROFIT_MARKET
    # brackets actually live) has occasionally returned a false "not
    # found" for a genuinely still-resting order -- confirmed live three
    # separate times, each one permanently orphaning a real position
    # because a single miss used to be treated as proof the order was
    # dead. This counter requires several consecutive misses before an
    # algo order is actually retired.
    dead_check_count = Column(Integer, nullable=False, default=0)

    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)