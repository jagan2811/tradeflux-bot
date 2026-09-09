from collections import deque
from typing import Optional, List

import pandas as pd
from sqlalchemy import text

from core.models.events import CandleEvent, SignalEvent, MarketTick
from core.models.enums import OrderType, OrderSide
from strategies.base_strategy import BaseStrategy
from features.indicators import TechnicalIndicators
from database.connection import AsyncSessionLocal


class EMACrossStrategy(BaseStrategy):
    """
    Generates signals when a fast EMA crosses a slow EMA.
    Uses TechnicalIndicators.calculate_ema() (pandas .ewm) for a true
    exponential moving average instead of a plain arithmetic mean.
    """

    def __init__(
        self,
        strategy_id: str,
        symbol: str,
        bot_id: int = 0,
        fast_period: int = 9,
        slow_period: int = 21,
    ):
        super().__init__(strategy_id, symbol, bot_id)
        self.fast_period = fast_period
        self.slow_period = slow_period
        # 3× the slow period gives EMA enough history to converge
        self._closes: deque = deque(maxlen=max(slow_period * 3, 50))

        # Default fallback, overwritten by refresh_config() from bot_configs.
        self.config = {"investment_amount": 10000.0}

    async def on_tick(self, tick: MarketTick) -> Optional[SignalEvent]:
        """Tick-based trading not implemented for this strategy."""
        return None

    async def refresh_config(self):
        """Fetches the latest user constraints (investment_amount) from the DB."""
        async with AsyncSessionLocal() as session:
            result = await session.execute(
                text("SELECT * FROM bot_configs WHERE bot_id = :bot_id"),
                {"bot_id": self.bot_id},
            )
            row = result.mappings().fetchone()
            if row:
                self.config = dict(row)

    async def process_candle(self, candle: CandleEvent) -> List[SignalEvent]:
        # Respect the paused flag set by the engine's bot command poller
        if self.is_paused:
            return []

        if candle.symbol != self.symbol:
            return []

        self._closes.append(candle.close)

        if len(self._closes) < self.slow_period + 1:
            return []

        series = pd.Series(list(self._closes))
        fast_ema = TechnicalIndicators.calculate_ema(series, self.fast_period)
        slow_ema = TechnicalIndicators.calculate_ema(series, self.slow_period)

        curr_fast, prev_fast = fast_ema.iloc[-1], fast_ema.iloc[-2]
        curr_slow, prev_slow = slow_ema.iloc[-1], slow_ema.iloc[-2]

        crossover_strength = abs(curr_fast - curr_slow) / curr_slow if curr_slow else 0.0
        confidence = min(round(0.5 + crossover_strength * 10, 4), 1.0)

        signals = []

        # Only ever propose a new entry while flat. Position state is read
        # from the OMS's confirmed-fill ledger (self.is_flat()), never
        # tracked locally — a blocked/rejected/timed-out order can no
        # longer leave this strategy believing it holds a position it
        # doesn't. Once in a position, its stop-loss/take-profit brackets
        # (placed by execution/oms/order_manager.py on fill) are what
        # close it — an opposite crossover while already in a position is
        # intentionally ignored rather than used to "reverse", since a
        # signal-driven reversal bypassed real fill confirmation before.
        if not self.is_flat():
            return []

        # Size off the configured investment_amount rather than a fixed
        # unit count — a fixed 0.01 units is a very different notional on
        # BTC vs. SOL, and on lower-priced symbols was landing below the
        # exchange's $50 minimum-notional (see risk/limits.py) and getting
        # rejected outright. Mirrors ScalpingStrategy's 20%-of-investment
        # convention (raised from 5% so a $250 bot still clears the $50
        # floor: 250 * 0.05 = $12.50, below the minimum; 250 * 0.20 = $50).
        trade_capital = self.config["investment_amount"] * 0.20
        trade_qty = round(trade_capital / candle.close, 6) if candle.close else 0.0
        if trade_qty <= 0:
            return []

        # Bullish crossover
        if prev_fast <= prev_slow and curr_fast > curr_slow:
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

        # Bearish crossover
        elif prev_fast >= prev_slow and curr_fast < curr_slow:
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