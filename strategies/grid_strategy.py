from typing import Optional, List

from sqlalchemy import text

from core.models.events import CandleEvent, SignalEvent, MarketTick
from core.models.enums import OrderType, OrderSide
from strategies.base_strategy import BaseStrategy
from database.connection import AsyncSessionLocal


class GridStrategy(BaseStrategy):
    """
    Grid-bounded, single-position mean-reversion strategy.

    Not a textbook grid bot (which keeps many resting buy/sell orders
    live across every level of the range simultaneously) — this project's
    OMS/risk/kill-switch machinery is all built around "at most one open
    position per bot at a time", so this strategy works within that
    constraint instead of requiring a rearchitecture:

      - grid_lower/grid_upper define the tradeable price range; outside
        it, no signals are generated at all.
      - grid_upper - grid_lower is divided into `grids` equal cells.
        Buying only happens when price dips to a NEW lower cell than the
        last one this bot entered at (so a tight chop at one level
        doesn't cause repeated re-entries) — this "walks down" the grid
        on the way in, exactly like a real grid bot's ladder of buy
        orders, just one rung at a time instead of all at once.
      - The exit target is the top of that same cell (one grid spacing
        above entry) rather than a flat take-profit percentage — that's
        what actually makes "Number of Grids" mean something.
      - stop_loss_pct (from bot_configs, same field every other bot uses)
        is kept as a hard safety net in case price breaks out of the
        whole range instead of oscillating within it.
      - Auto-compound: realized PnL already booked by this bot is queried
        each refresh and added to the capital used for sizing the next
        entry, so a winning bot's position size grows over time instead
        of being pinned to the flat investment_amount / grids per trade.
      - Once flat again (a bracket fired), the "last entry cell" memory
        resets, so the same cell can transact again on the next dip —
        this is ordinary strategy memory, not position-truth state: it
        only ever influences *whether to propose a new entry*, never
        *whether a position is currently open* (that's still delegated
        entirely to self.is_flat(), backed by the OMS's confirmed-fill
        ledger, same as every other strategy).
    """

    # No indicator history to warm, and replaying old candles would set
    # _last_entry_cell from signals that were never traded.
    needs_warmup = False

    def __init__(self, strategy_id: str, symbol: str, bot_id: int = 0):
        super().__init__(strategy_id, symbol, bot_id)
        self.config = {
            "grid_lower": 25000.0,
            "grid_upper": 45000.0,
            "grids": 20,
            "investment_amount": 10000.0,
            "stop_loss_pct": 5.0,
            "auto_compound": True,
        }
        self._compounded_profit = 0.0
        self._last_entry_cell: Optional[int] = None
        self._was_flat = True

    async def on_tick(self, tick: MarketTick) -> Optional[SignalEvent]:
        """Tick-based trading not implemented for this strategy."""
        return None

    async def refresh_config(self):
        """Fetches the latest grid constraints and this bot's realized PnL (for compounding)."""
        async with AsyncSessionLocal() as session:
            result = await session.execute(
                text("SELECT * FROM bot_configs WHERE bot_id = :bot_id"),
                {"bot_id": self.bot_id},
            )
            row = result.mappings().fetchone()
            if row:
                self.config = dict(row)

            if self.config.get("auto_compound"):
                pnl_result = await session.execute(
                    text("SELECT COALESCE(SUM(realized_pnl), 0) FROM positions WHERE bot_id = :bot_id AND status = 'CLOSED'"),
                    {"bot_id": self.bot_id},
                )
                self._compounded_profit = max(0.0, float(pnl_result.scalar() or 0.0))
            else:
                self._compounded_profit = 0.0

    def _grid_spacing(self) -> float:
        grids = max(1, int(self.config.get("grids") or 20))
        span = float(self.config["grid_upper"]) - float(self.config["grid_lower"])
        return span / grids

    def _cell_index(self, price: float) -> int:
        grids = max(1, int(self.config.get("grids") or 20))
        spacing = self._grid_spacing()
        if spacing <= 0:
            return 0
        idx = int((price - float(self.config["grid_lower"])) // spacing)
        return max(0, min(idx, grids - 1))

    async def process_candle(self, candle: CandleEvent) -> List[SignalEvent]:
        if self.is_paused or candle.symbol != self.symbol:
            return []

        now_flat = self.is_flat()
        if not now_flat:
            self._was_flat = False
            return []
        if not self._was_flat and now_flat:
            # A bracket just fired — this cell (or any cell) can trade again.
            self._last_entry_cell = None
        self._was_flat = True

        grid_lower = float(self.config["grid_lower"])
        grid_upper = float(self.config["grid_upper"])
        close = candle.close

        if not (grid_lower <= close <= grid_upper) or grid_upper <= grid_lower:
            return []

        cell = self._cell_index(close)
        if self._last_entry_cell is not None and cell >= self._last_entry_cell:
            return []  # not a new low relative to our last entry — don't re-buy the same dip

        spacing = self._grid_spacing()
        grids = max(1, int(self.config.get("grids") or 20))
        investment_amount = float(self.config.get("investment_amount") or 10000.0)

        capital_per_cell = (investment_amount / grids) + self._compounded_profit
        if capital_per_cell <= 0 or close <= 0:
            return []
        qty = round(capital_per_cell / close, 6)
        if qty <= 0:
            return []

        take_profit_price = grid_lower + (cell + 1) * spacing
        sl_pct = float(self.config.get("stop_loss_pct") or 5.0) / 100.0
        stop_loss_price = close * (1 - sl_pct)

        self._last_entry_cell = cell

        return [SignalEvent(
            strategy_id=self.strategy_id,
            bot_id=self.bot_id,
            symbol=self.symbol,
            side=OrderSide.BUY,
            order_type=OrderType.MARKET,
            confidence=0.6,
            suggested_quantity=qty,
            suggested_price=close,
            take_profit_price=take_profit_price,
            stop_loss_price=stop_loss_price,
        )]
