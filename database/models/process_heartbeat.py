from sqlalchemy import Column, String, DateTime, Integer

from database.models.orm_base import Base
from core.time_utils import utcnow


class ProcessHeartbeat(Base):
    """
    DB-backed singleton lock + liveness heartbeat for long-running worker
    processes (trading_engine, monitor_loop, api_server). One row per
    process name; core/singleton_lock.py claims it atomically at startup
    and refreshes updated_at periodically while running.

    Exists because nothing previously stopped two instances of
    trading_engine.py from running against the same live account at once —
    confirmed live: this let a real exchange position flip LONG/SHORT four
    times in ~40 minutes before it was caught by hand.

    pid: this process's OS process ID, recorded at startup — lets
    apps/api/api_server.py's /api/system/restart-all endpoint find and
    kill the right process instead of guessing.
    """
    __tablename__ = "process_heartbeats"

    process_name = Column(String(50), primary_key=True)
    instance_id = Column(String(36), nullable=False)
    started_at = Column(DateTime, nullable=False, default=utcnow)
    updated_at = Column(DateTime, nullable=False, default=utcnow, onupdate=utcnow)
    pid = Column(Integer, nullable=True)
