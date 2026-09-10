from sqlalchemy import Column, String, DateTime
from datetime import datetime

from database.models.orm_base import Base


class ProcessHeartbeat(Base):
    """
    DB-backed singleton lock + liveness heartbeat for long-running worker
    processes (trading_engine, monitor_loop). One row per process name;
    core/singleton_lock.py claims it atomically at startup and refreshes
    updated_at periodically while running.

    Exists because nothing previously stopped two instances of
    trading_engine.py from running against the same live account at once —
    confirmed live: this let a real exchange position flip LONG/SHORT four
    times in ~40 minutes before it was caught by hand.
    """
    __tablename__ = "process_heartbeats"

    process_name = Column(String(50), primary_key=True)
    instance_id = Column(String(36), nullable=False)
    started_at = Column(DateTime, nullable=False, default=datetime.utcnow)
    updated_at = Column(DateTime, nullable=False, default=datetime.utcnow, onupdate=datetime.utcnow)
