from sqlalchemy import Column, String, Float

from database.models.orm_base import Base


class SystemSetting(Base):
    """
    Numeric counterpart to system_flags (which is boolean-only) -- shared
    tunable values read/written by all processes, adjustable live from the
    dashboard without a restart. Currently just min_signal_confidence,
    polled by trading_engine.py the same way it polls the kill switch.
    """
    __tablename__ = "system_settings"

    key = Column(String(50), primary_key=True)
    value = Column(Float, nullable=False)
