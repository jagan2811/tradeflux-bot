from dataclasses import dataclass
from datetime import datetime
from typing import Dict, List, Optional, Tuple

from database.connection import AsyncSessionLocal
from database.repository import TradingRepository
from database.models.position import Position
from core.logging import setup_logger
from core.time_utils import utcnow

logger = setup_logger("PositionStore")

# Safety valve for the pending-entry marker (see mark_pending/is_flat
# below): if nothing ever clears it -- which should never happen, since
# every code path that can end an entry order's life (fill, reject,
# expire, or the reconciliation loop's own direct EXPIRE write) clears it
# -- treat the bot/symbol as flat again after this long rather than
# blocking new entries forever on a bug elsewhere. Comfortably above
# STALE_ORDER_TIMEOUT_SECONDS + one reconciliation cycle so it never fires
# during the normal PENDING_NEW -> terminal resolution window.
_PENDING_ENTRY_MAX_AGE_SECONDS = 120.0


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

        # (bot_id, symbol) -> (client_order_id, marked_at) for an entry
        # order that has been submitted but not yet resolved (filled,
        # rejected, expired). Without this, is_flat() only ever reflects
        # a *confirmed fill* (by design -- see the class docstring), which
        # leaves a real gap: a signal on candle N submits an entry that
        # hasn't filled yet, and a signal on candle N+1 (or a concurrent
        # signal from another path) still sees is_flat()==True and submits
        # a second, duplicate entry. See ORDER_LIFECYCLE_AUDIT.md's D8/R2.
        self._pending: Dict[Tuple[int, str], Tuple[str, datetime]] = {}
        # Notional each pending entry was approved for -- counted toward
        # portfolio exposure until the entry fills or dies (see
        # committed_count/committed_notional).
        self._pending_notional: Dict[Tuple[int, str], float] = {}

        # symbol -> (signed quantity, entry price) for positions Binance holds
        # on coins where this ledger has none -- set by the engine's untracked-
        # position check (TradingEngine._check_untracked_positions). They count
        # toward the portfolio limits (committed_*) and block new entries on
        # that coin (OrderManager.submit_entry).
        self.external_positions: Dict[str, Tuple[float, Optional[float]]] = {}

    async def load_from_db(self) -> None:
        """Seeds the cache from the DB — call once at engine startup (restart recovery)."""
        async with AsyncSessionLocal() as session:
            repo = TradingRepository(session)
            positions = await repo.list_open_positions()
            self._cache = {
                (p.bot_id, p.symbol): PositionSnapshot.from_orm(p) for p in positions
            }
        logger.info(f"PositionStore loaded {len(self._cache)} open position(s) from DB.")

    def mark_pending(self, bot_id: int, symbol: str, client_order_id: str, notional: float = 0.0) -> None:
        """
        Records that an entry order is in flight for (bot_id, symbol) --
        called by OrderManager.submit_entry right after the PENDING_NEW
        intent is durably written, under that key's per-(bot,symbol) lock
        so no other submit_entry can observe a stale is_flat() in between.
        Must be paired with a later clear_pending() once the order's fate
        is known one way or another (see is_flat()'s docstring for what
        happens if that never occurs). `notional` is the entry's approved
        size, reserved against the portfolio limits until then (see
        committed_count/committed_notional).
        """
        self._pending[(bot_id, symbol)] = (client_order_id, utcnow())
        self._pending_notional[(bot_id, symbol)] = notional

    def clear_pending(self, bot_id: int, symbol: str, client_order_id: Optional[str] = None) -> None:
        """
        Clears a pending-entry marker. If client_order_id is given, only
        clears it when it still matches the currently-pending order for
        this key -- guards against a late/duplicate terminal event for an
        *old* attempt clearing a marker a newer attempt has since set
        (shouldn't happen given the per-key lock, but cheap to make safe).
        """
        key = (bot_id, symbol)
        if client_order_id is None or self._pending.get(key, (None, None))[0] == client_order_id:
            self._pending.pop(key, None)
            self._pending_notional.pop(key, None)

    def is_flat(self, bot_id: int, symbol: str) -> bool:
        key = (bot_id, symbol)
        if key in self._cache:
            return False

        pending = self._pending.get(key)
        if pending is None:
            return True

        _, marked_at = pending
        if (utcnow() - marked_at).total_seconds() > _PENDING_ENTRY_MAX_AGE_SECONDS:
            # Safety valve -- see _PENDING_ENTRY_MAX_AGE_SECONDS. Whatever
            # became of the old order is now reconciliation's problem, not
            # a reason to block every future entry for this bot/symbol.
            logger.warning(
                f"Pending-entry marker for bot={bot_id} {symbol} is older than "
                f"{_PENDING_ENTRY_MAX_AGE_SECONDS:.0f}s with no resolution -- "
                f"clearing it and treating the bot as flat again."
            )
            self._pending.pop(key, None)
            self._pending_notional.pop(key, None)
            return True
        return False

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

    def _reserved_keys(self) -> List[Tuple[int, str]]:
        """Pending entries that still hold a reservation: not filled yet (no
        open position for the key) and younger than the safety-valve age
        is_flat() uses, so the two never disagree about an old marker."""
        now = utcnow()
        return [
            key for key, (_, marked_at) in self._pending.items()
            if key not in self._cache
            and (now - marked_at).total_seconds() <= _PENDING_ENTRY_MAX_AGE_SECONDS
        ]

    def pending_symbols(self) -> set:
        """Coins with an entry submitted but not yet resolved -- a Binance
        position on one of these is most likely that entry's fill arriving."""
        return {symbol for (_, symbol) in self._reserved_keys()}

    def committed_count(self) -> int:
        """
        Open positions plus entries submitted but not yet filled -- what the
        portfolio limits must be checked against. open_count() alone lags
        every entry by its fill latency: live, three entries sent within
        three seconds each saw the same count and filled the book to 51/50.
        """
        return len(self._cache) + len(self._reserved_keys()) + len(self.external_positions)

    def committed_notional(self, mark_prices: Dict[str, float]) -> float:
        """aggregate_notional() plus the approved notional of every pending entry
        and of every untracked Binance position (marked to market)."""
        external = sum(
            abs(qty) * (mark_prices.get(symbol) or entry or 0.0)
            for symbol, (qty, entry) in self.external_positions.items()
        )
        return self.aggregate_notional(mark_prices) + external + sum(
            self._pending_notional.get(key, 0.0) for key in self._reserved_keys()
        )

    def upsert(self, position: Position) -> None:
        self._cache[(position.bot_id, position.symbol)] = PositionSnapshot.from_orm(position)

    def remove(self, bot_id: int, symbol: str) -> None:
        self._cache.pop((bot_id, symbol), None)
