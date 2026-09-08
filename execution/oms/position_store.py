from dataclasses import dataclass
from typing import Dict, List, Optional, Tuple

from database.connection import AsyncSessionLocal
from database.repository import TradingRepository
from database.models.position import Position
from core.logging import setup_logger

logger = setup_logger("PositionStore")


@dataclass
class PositionSnapshot:
    """Read-only view of an open position, cheap to check from the hot path (strategies, OMS)."""
    id: int
    bot_id: int
    strategy_id: str
    symbol: str
    side: str
    size: float
    avg_entry_price: float
    take_profit_price: Optional[float]
    stop_loss_price: Optional[float]

    @classmethod
    def from_orm(cls, p: Position) -> "PositionSnapshot":
        return cls(
            id=p.id,
            bot_id=p.bot_id,
            strategy_id=p.strategy_id,
            symbol=p.symbol,
            side=p.side.value if hasattr(p.side, "value") else p.side,
            size=p.size,
            avg_entry_price=p.avg_entry_price,
            take_profit_price=p.take_profit_price,
            stop_loss_price=p.stop_loss_price,
        )


class PositionStore:
    """
    The single read path for "what is currently open" — an in-memory cache
    of open positions, seeded from the DB (the authoritative ledger) at
    startup and kept in sync by execution/oms/order_manager.py on every
    confirmed fill.

    Strategies read this (never mutate it) to decide whether they're
    already exposed to a symbol before emitting a new entry signal — this
    is what replaces the old pattern of each strategy tracking its own
    optimistic `current_position` flag, which caused phantom positions
    whenever an order failed after the flag had already been flipped.
    """

    def __init__(self):
        self._cache: Dict[Tuple[int, str], PositionSnapshot] = {}

    async def load_from_db(self) -> None:
        """Seeds the cache from the DB — call once at engine startup (restart recovery)."""
        async with AsyncSessionLocal() as session:
            repo = TradingRepository(session)
            positions = await repo.list_open_positions()
            self._cache = {
                (p.bot_id, p.symbol): PositionSnapshot.from_orm(p) for p in positions
            }
        logger.info(f"PositionStore loaded {len(self._cache)} open position(s) from DB.")

    def is_flat(self, bot_id: int, symbol: str) -> bool:
        return (bot_id, symbol) not in self._cache

    def get(self, bot_id: int, symbol: str) -> Optional[PositionSnapshot]:
        return self._cache.get((bot_id, symbol))

    def all_open(self) -> List[PositionSnapshot]:
        return list(self._cache.values())

    def open_count(self) -> int:
        return len(self._cache)

    def aggregate_notional(self, mark_prices: Dict[str, float]) -> float:
        """Sum of |size| * current mark price across every open position."""
        total = 0.0
        for snap in self._cache.values():
            mark = mark_prices.get(snap.symbol, snap.avg_entry_price)
            total += abs(snap.size) * mark
        return total

    def upsert(self, position: Position) -> None:
        self._cache[(position.bot_id, position.symbol)] = PositionSnapshot.from_orm(position)

    def remove(self, bot_id: int, symbol: str) -> None:
        self._cache.pop((bot_id, symbol), None)
