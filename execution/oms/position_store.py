from dataclasses import dataclass
from datetime import datetime
from typing import Dict, List, Optional, Tuple

from database.connection import AsyncSessionLocal
from database.repository import TradingRepository
from database.models.position import Position
from core.logging import setup_logger
from core.time_utils import utcnow

logger = setup_logger("PositionStore")

# A pending-entry marker older than this is checked against its order in
# the database on every reconciliation pass (OrderManager.
# _release_settled_pending_markers) and released only once that order has
# a final outcome. It used to be released after this long no matter what,
# so an entry whose outcome was still unknown (Binance unreachable) no
# longer blocked a second entry for the same bot.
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


def _side_sign(side) -> int:
    """+1 for a BUY / LONG, -1 for a SELL / SHORT."""
    value = side.value if hasattr(side, "value") else str(side)
    return -1 if value.upper() in ("SELL", "SHORT") else 1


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
        # +1 for a pending long, -1 for a short -- for the BTC-weighted
        # exposure cap (committed_exposures), which nets the two.
        self._pending_side: Dict[Tuple[int, str], int] = {}
        # (notional, side) still to fill on a limit entry that already opened
        # its position and keeps filling into it (OrderManager.
        # _grow_entry_position) -- counted toward the portfolio limits like a
        # pending entry until it ends.
        self._entry_remainder: Dict[Tuple[int, str], Tuple[float, int]] = {}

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
            # Entries sent but not yet resolved when the engine stopped keep
            # blocking (and reserving) their slot after a restart.
            pending = await repo.list_unresolved_entry_orders()
            now = utcnow()
            self._pending = {(o.bot_id, o.symbol): (o.client_order_id, now) for o in pending}
            self._pending_notional = {(o.bot_id, o.symbol): (o.price or 0.0) * (o.quantity or 0.0) for o in pending}
            self._pending_side = {(o.bot_id, o.symbol): _side_sign(o.side) for o in pending}
            self._entry_remainder = {
                (o.bot_id, o.symbol): (max(0.0, (o.quantity or 0.0) - (o.filled_quantity or 0.0)) * (o.price or 0.0),
                                       _side_sign(o.side))
                for o in await repo.list_working_entries_with_position()
            }
        logger.info(f"PositionStore loaded {len(self._cache)} open position(s) and {len(self._pending)} unresolved entr(ies) from DB.")

    def mark_pending(self, bot_id: int, symbol: str, client_order_id: str, notional: float = 0.0, side: int = 1) -> None:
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
        self._pending_side[(bot_id, symbol)] = side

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
            self._pending_side.pop(key, None)

    def set_entry_remainder(self, bot_id: int, symbol: str, notional: float, side: int) -> None:
        self._entry_remainder[(bot_id, symbol)] = (max(0.0, notional), side)

    def clear_entry_remainder(self, bot_id: int, symbol: str) -> None:
        self._entry_remainder.pop((bot_id, symbol), None)

    def is_flat(self, bot_id: int, symbol: str) -> bool:
        key = (bot_id, symbol)
        if key in self._cache:
            return False

        return key not in self._pending

    def pending_markers_older_than(self, seconds: float) -> List[Tuple[Tuple[int, str], str]]:
        """((bot_id, symbol), client_order_id) for markers older than
        `seconds` -- candidates for OrderManager._release_settled_pending_markers."""
        now = utcnow()
        return [
            (key, client_order_id) for key, (client_order_id, marked_at) in self._pending.items()
            if (now - marked_at).total_seconds() > seconds
        ]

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
        open position for the key). A marker holds its reservation until its
        order has an outcome, however long that takes."""
        return [key for key in self._pending if key not in self._cache]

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
        ) + sum(notional for notional, _ in self._entry_remainder.values())

    def committed_exposures(self, mark_prices: Dict[str, float]) -> List[Tuple[str, int, float]]:
        """(symbol, side, notional) for everything committed_notional counts --
        open positions marked to market, pending entries at their approved
        size, untracked Binance positions -- for the BTC-weighted exposure
        cap (risk/exposure_rules.py). side is +1 long, -1 short."""
        out = [
            (snap.symbol, 1 if snap.side == "LONG" else -1,
             abs(snap.size) * (mark_prices.get(snap.symbol) or snap.avg_entry_price))
            for snap in self._cache.values()
        ]
        out += [(key[1], self._pending_side.get(key, 1), self._pending_notional.get(key, 0.0)) for key in self._reserved_keys()]
        out += [(key[1], side, notional) for key, (notional, side) in self._entry_remainder.items()]
        out += [
            (symbol, 1 if qty > 0 else -1, abs(qty) * (mark_prices.get(symbol) or entry or 0.0))
            for symbol, (qty, entry) in self.external_positions.items()
        ]
        return out

    def upsert(self, position: Position) -> None:
        self._cache[(position.bot_id, position.symbol)] = PositionSnapshot.from_orm(position)

    def remove(self, bot_id: int, symbol: str) -> None:
        self._cache.pop((bot_id, symbol), None)
