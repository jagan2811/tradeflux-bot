from sqlalchemy import Column, Date, Float
from datetime import date

from database.models.orm_base import Base


class DailyEquitySnapshot(Base):
    """
    One row per UTC calendar day recording the account equity observed at
    the first check of that day. Gives the daily-drawdown kill switch
    (monitor_loop.py) a real, restart-safe baseline instead of a hardcoded
    mock — the drawdown check needs "equity at the start of today", which
    must survive process restarts within the same day.
    """
    __tablename__ = "daily_equity_snapshots"

    trading_day = Column(Date, primary_key=True, default=date.today)
    starting_equity = Column(Float, nullable=False)
