from sqlalchemy import Column, String, Float, DateTime, Integer, Enum as SQLEnum
from datetime import datetime

from database.models.orm_base import Base
from core.models.enums import OrderSide, OrderStatus, OrderType

class OrderExecution(Base):
    """SQLAlchemy model for tracking order lifecycle and trade executions."""
    __tablename__ = "order_executions"
    
    id = Column(Integer, primary_key=True, autoincrement=True)
    
    # Internal idempotency key
    client_order_id = Column(String(50), unique=True, index=True, nullable=False)
    
    # Exchange-provided identifier (nullable until confirmed by broker)
    exchange_order_id = Column(String(50), index=True)
    
    symbol = Column(String(20), index=True, nullable=False)
    side = Column(SQLEnum(OrderSide), nullable=False)
    order_type = Column(SQLEnum(OrderType), nullable=False)
    status = Column(SQLEnum(OrderStatus), nullable=False, default=OrderStatus.NEW)
    
    price = Column(Float, nullable=False)
    quantity = Column(Float, nullable=False)
    filled_quantity = Column(Float, default=0.0)
    
    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)