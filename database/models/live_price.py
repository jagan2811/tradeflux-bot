from sqlalchemy import Column, String, Float, DateTime
from database.models.orm_base import Base
from core.time_utils import utcnow


class LivePrice(Base):
    """
    Latest live tick price per symbol, written by trading_engine.py on
    every WS ticker message (throttled) and read by monitor_loop.py's
    drawdown check -- a sub-few-second-fresh alternative to the 1-minute
    candlesticks table, since crypto can move meaningfully within a
    single candle. Not a price history: one row per symbol, overwritten
    on every update.
    """
    __tablename__ = "live_prices"

    symbol = Column(String(20), primary_key=True)
    price = Column(Float, nullable=False)
    updated_at = Column(DateTime, nullable=False, default=utcnow, onupdate=utcnow)
