from sqlalchemy import BigInteger, Boolean, Column, DateTime, Float, Integer, String
from sqlalchemy.dialects.postgresql import JSONB

from database.models.orm_base import Base
from core.time_utils import utcnow


class EmergencyEvent(Base):
    """
    One emergency request -- "halt" (stop new entries), "close_all" (halt,
    then close every position) or "resume" -- and what came of it. Written
    by the API or the drawdown monitor (risk/emergency_events.py), carried
    out by the trading engine, which fills in acknowledged_at, the step
    outcomes the dashboard banner shows, and the final status:
    requested -> in_progress -> completed | failed.
    """
    __tablename__ = "emergency_events"

    id = Column(BigInteger, primary_key=True, autoincrement=True)
    created_at = Column(DateTime, nullable=False, default=utcnow)
    action = Column(String(20), nullable=False)
    source = Column(String(30), nullable=False)
    status = Column(String(20), nullable=False, default="requested")
    acknowledged_at = Column(DateTime, nullable=True)
    completed_at = Column(DateTime, nullable=True)
    steps = Column(JSONB, nullable=False, default=list)
    error = Column(String(500), nullable=True)


class EngineHealth(Base):
    """
    Single row (id=1) the trading engine refreshes every few seconds with
    what the dashboard can't see from its own process: whether the Binance
    fill stream is connected (NULL in paper mode, which has none) and when
    broker reconciliation last succeeded. The Resume check reads it.
    """
    __tablename__ = "engine_health"

    id = Column(Integer, primary_key=True)
    instance_id = Column(String(36), nullable=False)
    user_stream_connected = Column(Boolean, nullable=True)
    last_broker_reconcile_at = Column(DateTime, nullable=True)
    # [{"key", "text"}] -- Binance account settings the bot can't trade with
    # (TradingEngine._check_account_modes). Empty when all is well.
    account_problems = Column(JSONB, nullable=False, default=list)
    # The BTC-weighted exposure cap's state for the Risk tab: exposure_pct,
    # cap_pct (null when off), betas_updated_at, coins, median_beta.
    exposure = Column(JSONB, nullable=True)
    # Bot-to-Binance round trip, median of the last few pings (ms); NULL in
    # paper mode and before the first ping.
    binance_latency_ms = Column(Float, nullable=True)
    updated_at = Column(DateTime, nullable=False, default=utcnow)
