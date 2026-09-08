from sqlalchemy import Column, String, Boolean, DateTime, Integer
from datetime import datetime

from database.models.orm_base import Base


class SystemFlag(Base):
    """
    Shared boolean flags read/written by all three processes (api_server,
    trading_engine, monitor_loop) — currently just the kill switch.
    Replaces the raw-SQL `system_flags` table from the old create_table.py
    so it is managed by Alembic like every other table.
    """
    __tablename__ = "system_flags"

    key = Column(String(50), primary_key=True)
    value = Column(Boolean, nullable=False, default=False)


class BotStatus(Base):
    """
    Desired run-state for each bot (Running / Paused / Stopped), set by the
    dashboard's Start/Pause/Stop controls and polled by the trading engine.
    """
    __tablename__ = "bot_status"

    bot_id = Column(Integer, primary_key=True)
    status = Column(String(10), nullable=False, default="Running")
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)
