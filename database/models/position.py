from sqlalchemy import Column, String, Float, DateTime, Integer, Boolean, Enum as SQLEnum
from sqlalchemy.dialects.postgresql import JSONB

from database.models.orm_base import Base
from core.models.enums import PositionSide, PositionStatus
from core.time_utils import utcnow


class Position(Base):
    """
    SQLAlchemy model for the position ledger — the single source of truth
    for "what do we currently own". Rows are created/updated only from
    confirmed execution reports (see execution/oms/order_manager.py),
    never from strategy signal generation.

    At most one row with status=OPEN should exist per (bot_id, symbol) at
    a time; that invariant is enforced in code (PositionStore), not by a
    DB constraint, so historical closed positions can accumulate as
    separate rows for PnL history/analytics.
    """
    __tablename__ = "positions"

    id = Column(Integer, primary_key=True, autoincrement=True)

    bot_id = Column(Integer, index=True, nullable=False)
    strategy_id = Column(String(50), index=True, nullable=False)
    symbol = Column(String(20), index=True, nullable=False)

    side = Column(SQLEnum(PositionSide), nullable=False)
    size = Column(Float, nullable=False, default=0.0)
    avg_entry_price = Column(Float, nullable=False, default=0.0)

    realized_pnl = Column(Float, nullable=False, default=0.0)
    commission_paid = Column(Float, nullable=False, default=0.0)

    take_profit_price = Column(Float, nullable=True)
    stop_loss_price = Column(Float, nullable=True)

    status = Column(SQLEnum(PositionStatus), nullable=False, default=PositionStatus.OPEN, index=True)

    # Set by the dashboard's "Market Close Position" / "Limit Close Position"
    # buttons (POST /api/positions/{id}/close); the trading engine's
    # _poll_manual_close_requests picks it up within a few seconds and
    # flattens the position, the same code path the emergency kill switch
    # uses for a single position. close_limit_price is NULL for a market
    # close (immediate), or set for a limit close (rests at that price
    # instead of filling immediately).
    close_requested = Column(Boolean, nullable=False, default=False)
    close_limit_price = Column(Float, nullable=True)

    # Set by the dashboard's "Edit Take Profit" action (POST
    # /api/positions/{id}/take-profit); the trading engine's
    # _poll_take_profit_update_requests picks it up within a few seconds
    # and replaces the resting TAKE_PROFIT_MARKET order at this price.
    # Unlike close_requested, this does NOT stay true until the position
    # closes -- a TP replace is one decisive cancel-then-place action, not
    # a resting order that can take hours to fill, so the poll clears it
    # back to NULL as soon as it has been acted on once (see
    # OrderManager.update_take_profit).
    pending_take_profit_price = Column(Float, nullable=True)

    # Same as pending_take_profit_price above, but for the dashboard's
    # "Edit Stop Loss" action (POST /api/positions/{id}/stop-loss) and
    # OrderManager.update_stop_loss.
    pending_stop_loss_price = Column(Float, nullable=True)

    # Why the last take-profit/stop-loss edit was refused, per leg:
    # {"TP": {"message", "code", "price", "at"}}. Written when Binance
    # rejects an edit outright (OrderManager._record_exit_edit_failure);
    # a leg's entry is removed by a successful edit, a new edit request, or
    # the dashboard's Dismiss.
    exit_edit_errors = Column(JSONB, nullable=True)

    opened_at = Column(DateTime, default=utcnow)
    closed_at = Column(DateTime, nullable=True)
    updated_at = Column(DateTime, default=utcnow, onupdate=utcnow)
