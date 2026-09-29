from sqlalchemy import Boolean, Column, DateTime, Float, String

from database.models.orm_base import Base
from core.time_utils import utcnow


class UntrackedPosition(Base):
    """
    A position Binance holds on a coin where the bot's ledger has none -- a
    fill the bot never booked, a manual trade, or what's left after a
    partial liquidation. Written by TradingEngine._check_untracked_positions
    once it has been seen on two position checks in a row, removed once
    Binance no longer shows it. While a row exists the position counts
    toward the portfolio limits and the bot won't open new entries on that
    coin. quantity is signed: negative is short.
    """
    __tablename__ = "untracked_positions"

    symbol = Column(String(30), primary_key=True)
    quantity = Column(Float, nullable=False)
    entry_price = Column(Float, nullable=True)
    first_seen_at = Column(DateTime, nullable=False, default=utcnow)
    last_seen_at = Column(DateTime, nullable=False, default=utcnow)
    # Set by the dashboard's "Close at market"; the engine closes it with a
    # reduce-only market order and clears the flag (close_error if that fails).
    close_requested = Column(Boolean, nullable=False, default=False)
    close_error = Column(String(255), nullable=True)
