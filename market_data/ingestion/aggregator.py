import asyncio
from typing import List

from core.models.events import CandleEvent
from core.logging import setup_logger
from database.connection import AsyncSessionLocal
from database.repository import TradingRepository

logger = setup_logger("DataAggregator")


class EventAggregator:
    """
    Batches incoming high-frequency market events and flushes them to the
    database asynchronously to prevent I/O blocking in the main trading loop.

    Opens a short-lived session per flush (via AsyncSessionLocal) rather
    than being handed one bound session at construction time — a single
    long-lived AsyncSession is not safe to use concurrently across asyncio
    tasks, and this aggregator's periodic flush task runs alongside other
    tasks (signal execution, polling loops) on the same event loop.
    """
    def __init__(self, batch_size: int = 100, flush_interval_sec: float = 5.0):
        self.batch_size = batch_size
        self.flush_interval_sec = flush_interval_sec
        self._candle_buffer: List[CandleEvent] = []
        self._lock = asyncio.Lock()
        self.is_running = False

    async def add_candle(self, event: CandleEvent):
        """Thread-safe append to the flush buffer. Triggers a flush if batch size is reached."""
        should_flush = False
        async with self._lock:
            self._candle_buffer.append(event)
            # Check length inside the lock so no concurrent call can race
            # past this point with a stale count and trigger a double-flush
            if len(self._candle_buffer) >= self.batch_size:
                should_flush = True

        if should_flush:
            await self.flush()

    async def flush(self):
        """Flushes the current buffer to the database via a fresh, short-lived session."""
        async with self._lock:
            if not self._candle_buffer:
                return

            batch_to_write = self._candle_buffer[:]
            self._candle_buffer.clear()

        try:
            async with AsyncSessionLocal() as session:
                repository = TradingRepository(session)
                for candle in batch_to_write:
                    await repository.save_candle(candle)
            logger.debug(f"Flushed {len(batch_to_write)} candles to the database.")
        except Exception as e:
            logger.error(f"Failed to flush data batch to database: {e}")

    async def run_periodic_flush(self):
        """Background task to ensure data is saved even if batch limits aren't hit."""
        self.is_running = True
        while self.is_running:
            await asyncio.sleep(self.flush_interval_sec)
            await self.flush()

    def stop(self):
        self.is_running = False
