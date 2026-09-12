from sqlalchemy import Column, Integer, DateTime

from database.models.orm_base import Base
from core.time_utils import utcnow


class GoalBoardDay(Base):
    """
    Marks one day of the dashboard's Goal Board (a fixed 150-day
    compounding profit-target table, computed client-side from a simple
    formula -- nothing about the target amounts themselves needs to live
    here) as achieved. Only rows for ACHIEVED days exist; a day with no
    row is simply not yet marked. Global, not per-browser, same as
    notes/watchlist_symbols: anyone viewing the dashboard sees the same
    progress.
    """
    __tablename__ = "goal_board_days"

    day = Column(Integer, primary_key=True)
    achieved_at = Column(DateTime, nullable=False, default=utcnow)
