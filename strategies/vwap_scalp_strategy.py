from collections import deque
from datetime import timezone
from typing import Optional, List

import pandas as pd
from sqlalchemy import text

from core.models.events import CandleEvent, SignalEvent, MarketTick
from core.models.enums import OrderType, OrderSide
from strategies.base_strategy import BaseStrategy
from features.indicators import TechnicalIndicators
from database.connection import AsyncSessionLocal


class VWAPScalpStrategy(BaseStrategy):
    """
    Intraday mean-reversion scalp targeting a fixed, fee-aware net profit
    per trade (see target_pct) rather than "price reaches VWAP" the way
    VWAPReversionStrategy does -- a return to VWAP can be a much smaller
    or larger move than a specific target, which doesn't fit a strategy
    whose whole point is a defined per-trade profit goal.

    Entry requires TWO things to agree, not just a VWAP deviation:
      1. Price has deviated `deviation_atr_mult` ATRs away from the
         session VWAP -- using ATR (not a flat percentage) means the
         deviation threshold adapts to how volatile the symbol currently
         is, instead of triggering constantly on a quiet symbol or never
         on a wild one.
      2. RSI confirms the move is actually stretched (oversold for a BUY,
         overbought for a SELL), not just noisy chop around VWAP.

    A minimum-ATR filter (min_atr_pct) additionally skips symbols/periods
    too quiet for `target_pct` to be a realistic move at all -- entering
    a fixed-target scalp in a dead market just ties up capital waiting.

    TP/SL:
      - take_profit_price is target_pct away from entry, GROSS. Binance
        Futures taker fees are ~0.04% per side (~0.08% round-trip), so
        the realized NET profit is roughly target_pct minus that -- the
        default (1.10%) is deliberately set above the "1%" headline
        number for exactly this reason (see ORDER_LIFECYCLE_AUDIT.md's
        finding that this codebase's TP/SL math is otherwise fee-blind
        everywhere). Set target_pct lower if 1.10% net is too generous
        for your instrument's realistic intraday range.
      - stop_loss_price is stop_loss_atr_mult ATRs away from entry (not a
        flat percentage either) -- a volatility-scaled stop so the
        reward:risk ratio stays comparable across calm and wild symbols,
        rather than a fixed % stop that's too tight in a wild market and
        too loose in a calm one.
    """

    def __init__(
        self,
        strategy_id: str,
        symbol: str,
        bot_id: int = 0,
        rsi_period: int = 14,
        atr_period: int = 14,
        deviation_atr_mult: float = 1.5,
        rsi_oversold: float = 30.0,
        rsi_overbought: float = 70.0,
        min_atr_pct: float = 0.15,
        target_pct: float = 1.10,
        stop_loss_atr_mult: float = 1.0,
    ):
        super().__init__(strategy_id, symbol, bot_id)
        self.rsi_period = rsi_period
        self.atr_period = atr_period
        self.deviation_atr_mult = deviation_atr_mult
        self.rsi_oversold = rsi_oversold
        self.rsi_overbought = rsi_overbought
        self.min_atr_pct = min_atr_pct
        self.target_pct = target_pct
        self.stop_loss_atr_mult = stop_loss_atr_mult

        history_len = max(rsi_period, atr_period) * 3
        self._highs: deque = deque(maxlen=history_len)
        self._lows: deque = deque(maxlen=history_len)
        self._closes: deque = deque(maxlen=history_len)

        self._session_date = None
        self._cum_pv = 0.0
        self._cum_volume = 0.0

        # Default fallback, overwritten by refresh_config() from bot_configs.
        # grid_lower/grid_upper mirror the trade-zone safety gate
        # BollingerBandsStrategy/ScalpingStrategy already use -- wide open
        # (no-op) until a user configures a tighter range from the dashboard.
        self.config = {
            "grid_lower": 0.0,
            "grid_upper": 1_000_000.0,
            "investment_amount": 10000.0,
        }

    async def on_tick(self, tick: MarketTick) -> Optional[SignalEvent]:
        """Tick-based trading not implemented for this strategy."""
        return None

    async def refresh_config(self):
        """Fetches the latest user constraints (investment_amount, grid band) from the DB."""
        async with AsyncSessionLocal() as session:
            result = await session.execute(
                text("SELECT * FROM bot_configs WHERE bot_id = :bot_id"),
                {"bot_id": self.bot_id},
            )
            row = result.mappings().fetchone()
            if row:
                self.config = dict(row)

    def _update_vwap(self, candle: CandleEvent) -> float:
        """Same session-anchored running-sum VWAP as VWAPReversionStrategy
        -- resets at each UTC day boundary rather than being a rolling window."""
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
        self._highs.append(candle.high)
        self._lows.append(candle.low)
        self._closes.append(candle.close)

        min_len = max(self.rsi_period, self.atr_period) + 1
        if len(self._closes) < min_len:
            return []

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

        highs = pd.Series(list(self._highs))
        lows = pd.Series(list(self._lows))
        closes = pd.Series(list(self._closes))

        atr = TechnicalIndicators.calculate_atr(highs, lows, closes, self.atr_period).iloc[-1]
        rsi = TechnicalIndicators.calculate_rsi(closes, self.rsi_period).iloc[-1]

        if pd.isna(atr) or pd.isna(rsi) or atr <= 0:
            return []

        # Skip symbols/periods too quiet for target_pct to be a realistic
        # move -- entering a fixed-target scalp in a dead market just
        # ties up capital waiting for a move that may not come.
        if (atr / close) * 100.0 < self.min_atr_pct:
            return []

        deviation_in_atr = (close - vwap) / atr

        investment_amount = float(self.config.get("investment_amount") or 10000.0)
        trade_capital = investment_amount * 0.20
        trade_qty = round(trade_capital / close, 6) if close else 0.0
        if trade_qty <= 0:
            return []

        signals = []

        if deviation_in_atr <= -self.deviation_atr_mult and rsi <= self.rsi_oversold:
            deviation_extremity = min(1.0, abs(deviation_in_atr) / (self.deviation_atr_mult * 2))
            rsi_extremity = min(1.0, max(0.0, (self.rsi_oversold - rsi) / self.rsi_oversold))
            confidence = round(min(1.0, 0.5 + 0.25 * deviation_extremity + 0.25 * rsi_extremity), 4)
            signals.append(SignalEvent(
                strategy_id=self.strategy_id,
                bot_id=self.bot_id,
                symbol=self.symbol,
                side=OrderSide.BUY,
                order_type=OrderType.MARKET,
                confidence=confidence,
                suggested_quantity=trade_qty,
                suggested_price=close,
                take_profit_price=close * (1 + self.target_pct / 100.0),
                stop_loss_price=close - atr * self.stop_loss_atr_mult,
            ))

        elif deviation_in_atr >= self.deviation_atr_mult and rsi >= self.rsi_overbought:
            deviation_extremity = min(1.0, abs(deviation_in_atr) / (self.deviation_atr_mult * 2))
            rsi_extremity = min(1.0, max(0.0, (rsi - self.rsi_overbought) / (100.0 - self.rsi_overbought)))
            confidence = round(min(1.0, 0.5 + 0.25 * deviation_extremity + 0.25 * rsi_extremity), 4)
            signals.append(SignalEvent(
                strategy_id=self.strategy_id,
                bot_id=self.bot_id,
                symbol=self.symbol,
                side=OrderSide.SELL,
                order_type=OrderType.MARKET,
                confidence=confidence,
                suggested_quantity=trade_qty,
                suggested_price=close,
                take_profit_price=close * (1 - self.target_pct / 100.0),
                stop_loss_price=close + atr * self.stop_loss_atr_mult,
            ))

        return signals
