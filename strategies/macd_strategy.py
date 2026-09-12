from collections import deque
from typing import Optional, List

import pandas as pd
from sqlalchemy import text

from core.models.events import CandleEvent, SignalEvent, MarketTick
from core.models.enums import OrderType, OrderSide
from strategies.base_strategy import BaseStrategy
from features.indicators import TechnicalIndicators
from database.connection import AsyncSessionLocal


class MACDCrossStrategy(BaseStrategy):
    """
    Trend-following on MACD: BUY when the MACD line crosses above its own
    signal line (a bullish momentum shift), SELL on the opposite cross.
    Confidence scales with how wide the two lines have separated relative
    to price -- the same "how far past the trigger" idea EMACrossStrategy
    uses for its own crossover confidence.
    """

    def __init__(
        self,
        strategy_id: str,
        symbol: str,
        bot_id: int = 0,
        fast_period: int = 12,
        slow_period: int = 26,
        signal_period: int = 9,
    ):
        super().__init__(strategy_id, symbol, bot_id)
        self.fast_period = fast_period
        self.slow_period = slow_period
        self.signal_period = signal_period
        # The signal line is itself an EMA of the MACD line, which needs
        # the slow EMA to have converged first -- give both stages room.
        self._closes: deque = deque(maxlen=max((slow_period + signal_period) * 3, 100))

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

        self._closes.append(candle.close)

        min_len = self.slow_period + self.signal_period + 1
        if len(self._closes) < min_len:
            return []

        # Only ever propose a new entry while flat -- position state is
        # read from the OMS's confirmed-fill ledger, never tracked locally.
        if not self.is_flat():
            return []

        series = pd.Series(list(self._closes))
        macd_line, signal_line, _ = TechnicalIndicators.calculate_macd(
            series, self.fast_period, self.slow_period, self.signal_period
        )

        curr_macd, prev_macd = macd_line.iloc[-1], macd_line.iloc[-2]
        curr_sig, prev_sig = signal_line.iloc[-1], signal_line.iloc[-2]

        if pd.isna(curr_macd) or pd.isna(prev_macd) or pd.isna(curr_sig) or pd.isna(prev_sig):
            return []

        close = candle.close
        investment_amount = float(self.config.get("investment_amount") or 10000.0)
        trade_capital = investment_amount * 0.20
        trade_qty = round(trade_capital / close, 6) if close else 0.0
        if trade_qty <= 0:
            return []

        separation = abs(curr_macd - curr_sig) / close if close else 0.0
        confidence = min(round(0.5 + separation * 50, 4), 1.0)

        signals = []

        # Bullish cross: MACD line moves from at-or-below to above signal.
        if prev_macd <= prev_sig and curr_macd > curr_sig:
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

        # Bearish cross: MACD line moves from at-or-above to below signal.
        elif prev_macd >= prev_sig and curr_macd < curr_sig:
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
