from sqlalchemy import Column, Integer, Text, DateTime
from datetime import datetime

from database.models.orm_base import Base


class Note(Base):
    """
    Free-form notes for ideas/plans, managed entirely from the dashboard
    -- not tied to any bot, position, or strategy. Global, not
    per-browser, same as watchlist_symbols: anyone viewing the dashboard
    sees the same notes.
    """
    __tablename__ = "notes"

    id = Column(Integer, primary_key=True, autoincrement=True)
    content = Column(Text, nullable=False)
    created_at = Column(DateTime, nullable=False, default=datetime.utcnow)
    updated_at = Column(DateTime, nullable=False, default=datetime.utcnow, onupdate=datetime.utcnow)
