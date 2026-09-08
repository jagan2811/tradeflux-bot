from sqlalchemy import Column, String, Float, DateTime, Boolean
from datetime import datetime
from database.models.orm_base import Base

class Candlestick(Base):
    """
    SQLAlchemy model for OHLCV data. 
    Designed to be converted into a TimescaleDB hypertable in migrations.
    """
    __tablename__ = "candlesticks"
    
    # Composite primary key setup tailored for time-series data
    symbol = Column(String(20), primary_key=True, index=True)
    timestamp = Column(DateTime, primary_key=True, default=datetime.utcnow)
    interval = Column(String(5), primary_key=True)
    
    open = Column(Float, nullable=False)
    high = Column(Float, nullable=False)
    low = Column(Float, nullable=False)
    close = Column(Float, nullable=False)
    volume = Column(Float, nullable=False)
    is_closed = Column(Boolean, default=True)