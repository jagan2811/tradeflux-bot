from sqlalchemy import Column, Integer, String, DateTime, Text, JSON, Index

from database.models.orm_base import Base
from core.time_utils import utcnow


class AnomalyScan(Base):
    """
    One run of the anomaly scanner (monitoring/anomaly_scanner.py) --
    scheduled by monitor_loop.py or started from the dashboard's Anomaly
    Scanner page. Kept as history for that page.
    """
    __tablename__ = "anomaly_scans"

    id = Column(Integer, primary_key=True)
    trigger = Column(String(20), nullable=False)            # scheduled | manual
    status = Column(String(20), nullable=False)             # running | completed | failed
    started_at = Column(DateTime, nullable=False, default=utcnow)
    finished_at = Column(DateTime, nullable=True)
    duration_ms = Column(Integer, nullable=True)
    checks_run = Column(Integer, nullable=False, default=0)
    checks_failed = Column(Integer, nullable=False, default=0)
    findings = Column(Integer, nullable=False, default=0)
    critical = Column(Integer, nullable=False, default=0)
    warning = Column(Integer, nullable=False, default=0)
    info = Column(Integer, nullable=False, default=0)
    new_findings = Column(Integer, nullable=False, default=0)
    resolved = Column(Integer, nullable=False, default=0)
    error = Column(Text, nullable=True)


class Anomaly(Base):
    """
    One detected issue, tracked across scans by `fingerprint` (the check
    plus what it's about, e.g. "ledger_broker_mismatch:5381"): re-detected
    issues update the same row, and an open issue no scan finds any more is
    marked resolved automatically. `acknowledged` hides a known issue from
    the open list without resolving it.
    """
    __tablename__ = "anomalies"

    id = Column(Integer, primary_key=True)
    fingerprint = Column(String(200), nullable=False)
    check_key = Column(String(60), nullable=False)
    category = Column(String(20), nullable=False)           # trading | order | position | sync | risk | system
    severity = Column(String(10), nullable=False)           # critical | warning | info
    component = Column(String(120), nullable=False)
    title = Column(String(200), nullable=False)
    detail = Column(Text, nullable=False)
    recommendation = Column(Text, nullable=False)
    data = Column(JSON, nullable=True)
    status = Column(String(20), nullable=False, default="open")  # open | acknowledged | resolved
    first_seen_at = Column(DateTime, nullable=False, default=utcnow)
    last_seen_at = Column(DateTime, nullable=False, default=utcnow)
    resolved_at = Column(DateTime, nullable=True)
    acknowledged_at = Column(DateTime, nullable=True)
    occurrences = Column(Integer, nullable=False, default=1)
    last_scan_id = Column(Integer, nullable=True)

    __table_args__ = (
        Index("ix_anomalies_status", "status"),
        Index("ix_anomalies_fingerprint", "fingerprint"),
    )
