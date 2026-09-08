from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.future import select
from typing import List, Optional

from database.models.market import Candlestick
from database.models.execution import OrderExecution
from core.models.events import CandleEvent
from core.models.enums import OrderStatus
from core.logging import setup_logger

logger = setup_logger("DatabaseRepository")

class TradingRepository:
    """Data Access Object for encapsulating database CRUD operations."""
    
    def __init__(self, session: AsyncSession):
        self.session = session

    async def save_candle(self, event: CandleEvent) -> Candlestick:
        candle = Candlestick(
            symbol=event.symbol,
            timestamp=event.timestamp,
            interval=event.interval,
            open=event.open,
            high=event.high,
            low=event.low,
            close=event.close,
            volume=event.volume,
            is_closed=event.is_closed
        )
        self.session.add(candle)
        await self.session.commit()
        return candle

    async def save_execution(self, execution_data: dict) -> OrderExecution:
        execution = OrderExecution(**execution_data)
        self.session.add(execution)
        await self.session.commit()
        return execution

    async def get_open_orders(self, symbol: Optional[str] = None) -> List[OrderExecution]:
        query = select(OrderExecution).where(
            OrderExecution.status.in_([OrderStatus.NEW, OrderStatus.PARTIALLY_FILLED])
        )
        if symbol:
            query = query.where(OrderExecution.symbol == symbol)
            
        result = await self.session.execute(query)
        return result.scalars().all()