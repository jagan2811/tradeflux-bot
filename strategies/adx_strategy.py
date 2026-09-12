from collections import deque
from typing import Optional, List

import pandas as pd
from sqlalchemy import text

from core.models.events import CandleEvent, SignalEvent, MarketTick
from core.models.enums import OrderType, OrderSide
from strategies.base_strategy import BaseStrategy
from features.indicators import TechnicalIndicators
from database.connection import AsyncSessionLocal


class ADXTrendStrategy(BaseStrategy):
    """
    Trend-strength-gated directional strategy: ADX must be above
    `adx_threshold` (confirming a real trend is underway, not chop)
    before a +DI/-DI cross is acted on at all -- the same cross taken
    during a low-ADX range is exactly the whipsaw ADX exists to filter out.

    BUY  when +DI crosses above -DI while ADX confirms trend strength.
    SELL when -DI crosses above +DI while ADX confirms trend strength.
    """

    def __init__(
        self,
        strategy_id: str,
        symbol: str,
        bot_id: int = 0,
        adx_period: int = 14,
        adx_threshold: float = 25.0,
    ):
        super().__init__(strategy_id, symbol, bot_id)
        self.adx_period = adx_period
        self.adx_threshold = adx_threshold
        history_len = max(adx_period * 4, 60)
        self._highs: deque = deque(maxlen=history_len)
        self._lows: deque = deque(maxlen=history_len)
        self._closes: deque = deque(maxlen=history_len)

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
        if self.is_paused or candle.symbol != self.symbol:
            return []

        self._highs.append(candle.high)
        self._lows.append(candle.low)
        self._closes.append(candle.close)

        min_len = self.adx_period * 2 + 1
        if len(self._closes) < min_len:
            return []

        # Only ever propose a new entry while flat -- position state is
        # read from the OMS's confirmed-fill ledger, never tracked locally.
        if not self.is_flat():
            return []

        highs = pd.Series(list(self._highs))
        lows = pd.Series(list(self._lows))
        closes = pd.Series(list(self._closes))

        adx, plus_di, minus_di = TechnicalIndicators.calculate_adx(highs, lows, closes, self.adx_period)

        curr_adx = adx.iloc[-1]
        curr_plus, prev_plus = plus_di.iloc[-1], plus_di.iloc[-2]
        curr_minus, prev_minus = minus_di.iloc[-1], minus_di.iloc[-2]

        if pd.isna(curr_adx) or curr_adx < self.adx_threshold:
            return []  # no confirmed trend strength yet -- skip the DI cross entirely

        close = candle.close
        investment_amount = float(self.config.get("investment_amount") or 10000.0)
        trade_capital = investment_amount * 0.20
        trade_qty = round(trade_capital / close, 6) if close else 0.0
        if trade_qty <= 0:
            return []

        # Confidence scales with how far ADX sits above the threshold --
        # a barely-qualifying trend is less trustworthy than a strong one.
        strength = min(1.0, (curr_adx - self.adx_threshold) / self.adx_threshold)
        confidence = round(min(1.0, 0.5 + 0.5 * strength), 4)

        signals = []

        if prev_plus <= prev_minus and curr_plus > curr_minus:
            signals.append(SignalEvent(
                strategy_id=self.strategy_id,
                bot_id=self.bot_id,
                symbol=self.symbol,
                side=OrderSide.BUY,
                order_type=OrderType.MARKET,
                confidence=confidence,
                suggested_quantity=trade_qty,
                suggested_price=close,
            ))

        elif prev_minus <= prev_plus and curr_minus > curr_plus:
            signals.append(SignalEvent(
                strategy_id=self.strategy_id,
                bot_id=self.bot_id,
                symbol=self.symbol,
                side=OrderSide.SELL,
                order_type=OrderType.MARKET,
                confidence=confidence,
                suggested_quantity=trade_qty,
                suggested_price=close,
            ))

        return signals
