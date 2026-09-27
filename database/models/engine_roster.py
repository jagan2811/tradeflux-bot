from sqlalchemy import Boolean, Column, DateTime, Integer, String

from database.models.orm_base import Base
from core.time_utils import utcnow


class EngineBot(Base):
    """
    The bots the running trading engine actually has loaded, republished by
    TradingEngine._publish_roster every roster poll (~30 s). The Anomaly
    Scanner compares it against the `bots` table: a bot that shows
    "Running" in the dashboard but is missing here never produces a signal
    (confirmed live: the whole roster was recreated after a reset while the
    engine kept evaluating the deleted bots, silently, for 2h+).

    instance_id ties the rows to the engine process that wrote them
    (process_heartbeats.instance_id), so rows left by a previous run are
    never mistaken for the current engine's roster.
    """
    __tablename__ = "engine_bots"

    bot_id = Column(Integer, primary_key=True)
    symbol = Column(String(30), nullable=False)
    strategy_id = Column(String(50), nullable=False)
    instance_id = Column(String(36), nullable=False)
    loaded_at = Column(DateTime, nullable=False, default=utcnow)
    warmed = Column(Boolean, nullable=False, default=False)
    reported_at = Column(DateTime, nullable=False, default=utcnow)
