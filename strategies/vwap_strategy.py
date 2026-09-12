from datetime import timezone
from typing import Optional, List

from sqlalchemy import text

from core.models.events import CandleEvent, SignalEvent, MarketTick
from core.models.enums import OrderType, OrderSide
from strategies.base_strategy import BaseStrategy
from database.connection import AsyncSessionLocal


class VWAPReversionStrategy(BaseStrategy):
    """
    Intraday mean-reversion against the session Volume-Weighted Average
    Price. VWAP resets at each UTC day boundary (the standard convention
    -- it is a session-anchored average, not a rolling one) and is
    maintained here as running sums rather than recomputed from history
    each candle, since the session-reset boundary makes a fixed-length
    window the wrong shape for this indicator (see
    features/indicators.py's calculate_vwap for the stateless/rolling
    variant this strategy deliberately does NOT use).

    BUY  when price drops `deviation_pct` below VWAP (oversold relative
         to today's volume-weighted fair value) -- exit target is VWAP
         itself, the same "the mean *is* the thesis" pattern
         BollingerBandsStrategy uses for its middle band.
    SELL when price rises `deviation_pct` above VWAP.
    """

    def __init__(
        self,
        strategy_id: str,
        symbol: str,
        bot_id: int = 0,
        deviation_pct: float = 0.5,
    ):
        super().__init__(strategy_id, symbol, bot_id)
        self.deviation_pct = deviation_pct

        self._session_date = None
        self._cum_pv = 0.0
        self._cum_volume = 0.0

        self.config = {
            "grid_lower": 0.0,
            "grid_upper": 1_000_000.0,
            "investment_amount": 10000.0,
            "stop_loss_pct": 5.0,
        }

    async def on_tick(self, tick: MarketTick) -> Optional[SignalEvent]:
        """Tick-based trading not implemented for this strategy."""
        return None

    async def refresh_config(self):
        """Fetches the latest user constraints from TimescaleDB."""
        async with AsyncSessionLocal() as session:
            result = await session.execute(
                text("SELECT * FROM bot_configs WHERE bot_id = :bot_id"),
                {"bot_id": self.bot_id},
            )
            row = result.mappings().fetchone()
            if row:
                self.config = dict(row)

    def _update_vwap(self, candle: CandleEvent) -> float:
        ts = candle.timestamp
        candle_date = ts.astimezone(timezone.utc).date() if ts.tzinfo else ts.date()

        if self._session_date != candle_date:
            self._session_date = candle_date
            self._cum_pv = 0.0
            self._cum_volume = 0.0

        typical_price = (candle.high + candle.low + candle.close) / 3
        self._cum_pv += typical_price * candle.volume
        self._cum_volume += candle.volume

        if self._cum_volume <= 0:
            return candle.close
        return self._cum_pv / self._cum_volume

    async def process_candle(self, candle: CandleEvent) -> List[SignalEvent]:
        if self.is_paused or candle.symbol != self.symbol:
            return []

        vwap = self._update_vwap(candle)

        # Only ever propose a new entry while flat -- position state is
        # read from the OMS's confirmed-fill ledger, never tracked locally.
        if not self.is_flat():
            return []

        close = candle.close
        grid_lower = float(self.config.get("grid_lower") or 0.0)
        grid_upper = float(self.config.get("grid_upper") or 1_000_000.0)
        if not (grid_lower <= close <= grid_upper):
            return []

        if vwap <= 0:
            return []

        deviation_pct_actual = (close - vwap) / vwap * 100.0

        investment_amount = float(self.config.get("investment_amount") or 10000.0)
        sl_pct = float(self.config.get("stop_loss_pct") or 5.0) / 100.0
        trade_capital = investment_amount * 0.20
        trade_qty = round(trade_capital / close, 6) if close else 0.0
        if trade_qty <= 0:
            return []

        signals = []

        if deviation_pct_actual <= -self.deviation_pct:
            extremity = min(1.0, abs(deviation_pct_actual) / (self.deviation_pct * 3))
            confidence = round(min(1.0, 0.5 + 0.5 * extremity), 4)
            signals.append(SignalEvent(
                strategy_id=self.strategy_id,
                bot_id=self.bot_id,
                symbol=self.symbol,
                side=OrderSide.BUY,
                order_type=OrderType.MARKET,
                confidence=confidence,
                suggested_quantity=trade_qty,
                suggested_price=close,
                take_profit_price=vwap,
                stop_loss_price=close * (1 - sl_pct),
            ))

        elif deviation_pct_actual >= self.deviation_pct:
            extremity = min(1.0, abs(deviation_pct_actual) / (self.deviation_pct * 3))
            confidence = round(min(1.0, 0.5 + 0.5 * extremity), 4)
            signals.append(SignalEvent(
                strategy_id=self.strategy_id,
                bot_id=self.bot_id,
                symbol=self.symbol,
                side=OrderSide.SELL,
                order_type=OrderType.MARKET,
                confidence=confidence,
                suggested_quantity=trade_qty,
                suggested_price=close,
                take_profit_price=vwap,
                stop_loss_price=close * (1 + sl_pct),
            ))

        return signals
