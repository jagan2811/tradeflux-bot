from collections import deque
from typing import Optional, List

import pandas as pd

from core.models.events import CandleEvent, SignalEvent, MarketTick
from core.models.enums import OrderType, OrderSide
from strategies.base_strategy import BaseStrategy
from features.indicators import TechnicalIndicators
from database.connection import AsyncSessionLocal
from sqlalchemy import text


class ScalpingStrategy(BaseStrategy):
    """
    Micro mean-reversion scalper.

    Base pattern: three consecutive red candles → BUY, three green → SELL.
    That pattern alone is noisy, so it is now confirmed by two filters
    from TechnicalIndicators:

      • RSI  — only buy when oversold, only sell when overbought
      • ATR  — skip signals when volatility is too low for the move to
               clear fees, and size the trade relative to current ATR
    """

    def __init__(
        self,
        strategy_id: str,
        symbol: str,
        bot_id: int = 4,
        lookback: int = 3,
        rsi_period: int = 14,
        atr_period: int = 14,
        rsi_oversold: float = 40.0,
        rsi_overbought: float = 60.0,
    ):
        super().__init__(strategy_id, symbol, bot_id)
        self.lookback = lookback
        self.rsi_period = rsi_period
        self.atr_period = atr_period
        self.rsi_oversold = rsi_oversold
        self.rsi_overbought = rsi_overbought

        # Pattern window (last 3 candles)
        self.candles = deque(maxlen=lookback)

        # Longer OHLC history needed for RSI / ATR to converge
        history_len = max(rsi_period, atr_period) * 3
        self._highs:  deque = deque(maxlen=history_len)
        self._lows:   deque = deque(maxlen=history_len)
        self._closes: deque = deque(maxlen=history_len)

        # Default fallback constraints
        self.config = {
            "grid_lower": 25000.0,
            "grid_upper": 45000.0,
            "investment_amount": 10000.0,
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

    def _indicators(self):
        """
        Returns (rsi, atr) for the latest candle, or (None, None) if there
        is not yet enough history for either to be meaningful.
        """
        min_len = max(self.rsi_period, self.atr_period) + 1
        if len(self._closes) < min_len:
            return None, None

        closes = pd.Series(list(self._closes))
        highs  = pd.Series(list(self._highs))
        lows   = pd.Series(list(self._lows))

        rsi = TechnicalIndicators.calculate_rsi(closes, self.rsi_period).iloc[-1]
        atr = TechnicalIndicators.calculate_atr(
            highs, lows, closes, self.atr_period
        ).iloc[-1]

        if pd.isna(rsi) or pd.isna(atr):
            return None, None
        return float(rsi), float(atr)

    async def process_candle(self, candle: CandleEvent) -> List[SignalEvent]:
        # Respect the paused flag set by the engine's bot command poller
        if self.is_paused:
            return []

        if candle.symbol != self.symbol:
            return []

        # Update both the pattern window and the indicator history
        self.candles.append(candle)
        self._highs.append(candle.high)
        self._lows.append(candle.low)
        self._closes.append(candle.close)

        if len(self.candles) < self.lookback:
            return []

        # Only ever propose a new entry while flat. Previously this
        # strategy had NO position-state check at all, so it would
        # pyramid into a new entry on every consecutive candle that
        # matched the pattern. Position state is read from the OMS's
        # confirmed-fill ledger, never tracked locally.
        if not self.is_flat():
            return []

        # CONSTRAINT CHECK: halt if price breaches the user's grid zone
        if not (self.config["grid_lower"] <= candle.close <= self.config["grid_upper"]):
            return []

        rsi, atr = self._indicators()
        if rsi is None or atr is None:
            return []  # not enough history yet

        # VOLATILITY FILTER: skip if the range is too tight to clear fees.
        # 0.05% of price is a reasonable floor for a taker-fee round trip.
        min_atr = candle.close * 0.0005
        if atr < min_atr:
            return []

        c = list(self.candles)
        signals = []

        # ATR-scaled sizing: risk 20% of capital (raised from 5% so a $250
        # bot's baseline notional clears the $50 exchange minimum — see
        # risk/limits.py), scaled down further in high volatility below.
        trade_capital = self.config["investment_amount"] * 0.20
        volatility_scalar = min(1.0, min_atr / atr) if atr > 0 else 1.0
        trade_qty = round((trade_capital * volatility_scalar) / candle.close, 4)

        if trade_qty <= 0:
            return []

        # Confidence: pattern uniformity blended with RSI extremity
        bodies = [abs(x.close - x.open) for x in c]
        avg_body = sum(bodies) / len(bodies)
        body_var = sum((b - avg_body) ** 2 for b in bodies) / len(bodies)
        uniformity = max(0.0, min(1.0, 1.0 - (body_var / (avg_body ** 2 + 1e-9))))

        three_red   = all(x.open > x.close for x in c) and (c[0].close > c[1].close > c[2].close)
        three_green = all(x.close > x.open for x in c) and (c[0].close < c[1].close < c[2].close)

        # 1. Three red candles + RSI oversold → BUY (mean reversion)
        if three_red and rsi <= self.rsi_oversold:
            rsi_extremity = (self.rsi_oversold - rsi) / self.rsi_oversold
            confidence = round(min(1.0, max(0.5, 0.5 * uniformity + 0.5 * rsi_extremity + 0.5)), 4)
            signals.append(SignalEvent(
                strategy_id=self.strategy_id,
                bot_id=self.bot_id,
                symbol=self.symbol,
                side=OrderSide.BUY,
                order_type=OrderType.MARKET,
                confidence=confidence,
                suggested_quantity=trade_qty,
                suggested_price=candle.close,
            ))

        # 2. Three green candles + RSI overbought → SELL (mean reversion)
        elif three_green and rsi >= self.rsi_overbought:
            rsi_extremity = (rsi - self.rsi_overbought) / (100.0 - self.rsi_overbought)
            confidence = round(min(1.0, max(0.5, 0.5 * uniformity + 0.5 * rsi_extremity + 0.5)), 4)
            signals.append(SignalEvent(
                strategy_id=self.strategy_id,
                bot_id=self.bot_id,
                symbol=self.symbol,
                side=OrderSide.SELL,
                order_type=OrderType.MARKET,
                confidence=confidence,
                suggested_quantity=trade_qty,
                suggested_price=candle.close,
            ))

        return signals