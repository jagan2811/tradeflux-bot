from collections import deque
from typing import Optional, List

import pandas as pd
from sqlalchemy import text

from core.models.events import CandleEvent, SignalEvent, MarketTick
from core.models.enums import OrderType, OrderSide
from strategies.base_strategy import BaseStrategy
from features.indicators import TechnicalIndicators
from database.connection import AsyncSessionLocal


class VolumeBreakoutStrategy(BaseStrategy):
    """
    Breakout confirmed by volume: a new N-candle high/low on its own is
    noise as often as not, so this only acts when it comes with volume
    materially above its own rolling average (a real move should attract
    real participation) -- `volume_multiplier` x volume SMA is the bar.

    BUY  on a close above the highest close of the `lookback_period`
         window (measured over the candles BEFORE this one, so the
         breakout must clear a level this candle didn't itself set).
    SELL on a close below the lowest close of that same window.
    """

    def __init__(
        self,
        strategy_id: str,
        symbol: str,
        bot_id: int = 0,
        lookback_period: int = 20,
        volume_sma_period: int = 20,
        volume_multiplier: float = 1.5,
    ):
        super().__init__(strategy_id, symbol, bot_id)
        self.lookback_period = lookback_period
        self.volume_sma_period = volume_sma_period
        self.volume_multiplier = volume_multiplier

        history_len = max(lookback_period, volume_sma_period) * 3
        self._closes: deque = deque(maxlen=history_len)
        self._volumes: deque = deque(maxlen=history_len)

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

        min_len = max(self.lookback_period, self.volume_sma_period) + 1
        if len(self._closes) < min_len:
            self._closes.append(candle.close)
            self._volumes.append(candle.volume)
            return []

        # Snapshot the window as it stood BEFORE this candle -- the level
        # being broken must have been set by prior bars, not this one.
        prior_closes = list(self._closes)[-self.lookback_period:]
        prior_volumes = pd.Series(list(self._volumes))
        volume_sma = TechnicalIndicators.calculate_sma(prior_volumes, self.volume_sma_period).iloc[-1]

        self._closes.append(candle.close)
        self._volumes.append(candle.volume)

        # Only ever propose a new entry while flat -- position state is
        # read from the OMS's confirmed-fill ledger, never tracked locally.
        if not self.is_flat():
            return []

        if pd.isna(volume_sma) or volume_sma <= 0:
            return []

        volume_ratio = candle.volume / volume_sma
        if volume_ratio < self.volume_multiplier:
            return []

        close = candle.close
        prior_high = max(prior_closes)
        prior_low = min(prior_closes)

        investment_amount = float(self.config.get("investment_amount") or 10000.0)
        trade_capital = investment_amount * 0.20
        trade_qty = round(trade_capital / close, 6) if close else 0.0
        if trade_qty <= 0:
            return []

        # Confidence scales with how far volume outstrips the multiplier
        # bar itself -- a bare-minimum qualifying spike is less convincing
        # than a genuine surge.
        volume_extremity = min(1.0, (volume_ratio - self.volume_multiplier) / self.volume_multiplier)
        confidence = round(min(1.0, 0.5 + 0.5 * volume_extremity), 4)

        signals = []

        if close > prior_high:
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

        elif close < prior_low:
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
