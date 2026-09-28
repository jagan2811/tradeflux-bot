import asyncio
import time
from typing import Dict, List, Optional

from sqlalchemy import text

from core.logging import setup_logger
from core.time_utils import utcnow
from database.connection import AsyncSessionLocal

logger = setup_logger("SignalStore")

SIGNAL_RETENTION_DAYS = 90
_FLUSH_SECONDS = 2.0
_PRUNE_EVERY_SECONDS = 3600


class SignalRecorder:
    """
    Buffers every evaluated signal and writes them to the `signals` table
    in batches (database/models/signal.py), so a candle close that fires
    dozens of signals at once never waits on one DB round trip per signal
    before the next signal is handled. Best-effort by design: a failed
    write is logged and dropped -- analytics must never interfere with
    trading. Also prunes rows past SIGNAL_RETENTION_DAYS once an hour.
    """

    def __init__(self) -> None:
        self._buffer: List[Dict] = []
        self._last_prune = 0.0
        self.is_running = False

    def record(
        self, signal, decision: str, skip_reason: Optional[str] = None, client_order_id: Optional[str] = None,
    ) -> None:
        side = signal.side.value if hasattr(signal.side, "value") else str(signal.side)
        self._buffer.append({
            "created_at": utcnow(),
            "bot_id": signal.bot_id,
            "strategy_id": signal.strategy_id,
            "symbol": signal.symbol,
            "side": side,
            "confidence": float(signal.confidence),
            "entry_price": signal.suggested_price,
            "take_profit": signal.take_profit_price,
            "stop_loss": signal.stop_loss_price,
            "decision": decision,
            "skip_reason": (skip_reason or None) and skip_reason[:255],
            "client_order_id": client_order_id,
        })

    async def flush(self) -> None:
        if not self._buffer:
            return
        batch, self._buffer = self._buffer, []
        try:
            async with AsyncSessionLocal() as session:
                await session.execute(text("""
                    INSERT INTO signals (created_at, bot_id, strategy_id, symbol, side, confidence, entry_price,
                                         take_profit, stop_loss, decision, skip_reason, client_order_id)
                    VALUES (:created_at, :bot_id, :strategy_id, :symbol, :side, :confidence, :entry_price,
                            :take_profit, :stop_loss, :decision, :skip_reason, :client_order_id)
                """), batch)
                await session.commit()
        except Exception as e:
            logger.error(f"Could not store {len(batch)} signal(s) for analytics: {e}")

    async def prune(self) -> None:
        try:
            async with AsyncSessionLocal() as session:
                result = await session.execute(text(
                    f"DELETE FROM signals WHERE created_at < NOW() AT TIME ZONE 'utc' - INTERVAL '{SIGNAL_RETENTION_DAYS} days'"
                ))
                await session.commit()
                if result.rowcount:
                    logger.info(f"Pruned {result.rowcount} signal(s) older than {SIGNAL_RETENTION_DAYS} days.")
        except Exception as e:
            logger.error(f"Signal retention prune failed: {e}")

    async def run(self) -> None:
        self.is_running = True
        while self.is_running:
            await asyncio.sleep(_FLUSH_SECONDS)
            await self.flush()
            if time.monotonic() - self._last_prune > _PRUNE_EVERY_SECONDS:
                self._last_prune = time.monotonic()
                await self.prune()
