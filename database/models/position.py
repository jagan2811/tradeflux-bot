from sqlalchemy import Column, String, Float, DateTime, Integer, Boolean, Enum as SQLEnum
from datetime import datetime

from database.models.orm_base import Base
from core.models.enums import PositionSide, PositionStatus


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

    opened_at = Column(DateTime, default=datetime.utcnow)
    closed_at = Column(DateTime, nullable=True)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)
