from sqlalchemy import Column, Integer, String, Text, DateTime

from database.models.orm_base import Base
from core.time_utils import utcnow


class Note(Base):
    """
    Free-form notes for ideas/plans, managed entirely from the dashboard
    -- not tied to any bot, position, or strategy. Global, not
    per-browser, same as watchlist_symbols: anyone viewing the dashboard
    sees the same notes.
    """
    __tablename__ = "notes"

    id = Column(Integer, primary_key=True, autoincrement=True)
    # Null for notes written before titles existed -- the Notes page shows
    # their first line instead.
    title = Column(String(200), nullable=True)
    content = Column(Text, nullable=False)
    created_at = Column(DateTime, nullable=False, default=utcnow)
    updated_at = Column(DateTime, nullable=False, default=utcnow, onupdate=utcnow)
