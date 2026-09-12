from collections import deque
from typing import Optional, List

import pandas as pd
from sqlalchemy import text

from core.models.events import CandleEvent, SignalEvent, MarketTick
from core.models.enums import OrderType, OrderSide
from strategies.base_strategy import BaseStrategy
from features.indicators import TechnicalIndicators
from database.connection import AsyncSessionLocal


class ATRBreakoutStrategy(BaseStrategy):
    """
    Donchian-channel breakout, confirmed by expanding volatility: a break
    of the `channel_period`-candle high/low only counts when ATR itself
    is expanding (currently above its own rolling average) -- a breakout
    printed during contracting volatility is far more likely to be a
    fakeout than the start of a real move.

    Exit levels are ATR-multiples rather than a flat percentage (this
    strategy's whole thesis is volatility-relative), the same pattern
    BollingerBandsStrategy/GridStrategy use in setting their own
    take_profit_price/stop_loss_price instead of leaving it to the bot's
    flat stop_loss_pct/take_profit_pct config.
    """

    def __init__(
        self,
        strategy_id: str,
        symbol: str,
        bot_id: int = 0,
        channel_period: int = 20,
        atr_period: int = 14,
        atr_multiplier: float = 2.0,
    ):
        super().__init__(strategy_id, symbol, bot_id)
        self.channel_period = channel_period
        self.atr_period = atr_period
        self.atr_multiplier = atr_multiplier

        history_len = max(channel_period, atr_period) * 3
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

        min_len = max(self.channel_period, self.atr_period) + 1
        if len(self._closes) < min_len:
            self._highs.append(candle.high)
            self._lows.append(candle.low)
            self._closes.append(candle.close)
            return []

        # Snapshot the channel as it stood BEFORE this candle -- the level
        # being broken must have been set by prior bars, not this one.
        prior_highs = list(self._highs)[-self.channel_period:]
        prior_lows = list(self._lows)[-self.channel_period:]
        channel_high = max(prior_highs)
        channel_low = min(prior_lows)

        # ATR, unlike the channel, SHOULD include this candle -- volatility
        # expansion is a property of the current bar's own range, and
        # measuring it one bar late would mean a breakout can never be
        # confirmed on the very candle that produced it.
        self._highs.append(candle.high)
        self._lows.append(candle.low)
        self._closes.append(candle.close)

        highs = pd.Series(list(self._highs))
        lows = pd.Series(list(self._lows))
        closes = pd.Series(list(self._closes))
        atr_series = TechnicalIndicators.calculate_atr(highs, lows, closes, self.atr_period)
        atr_sma = TechnicalIndicators.calculate_sma(atr_series, self.atr_period)

        curr_atr = atr_series.iloc[-1]
        curr_atr_sma = atr_sma.iloc[-1]

        # Only ever propose a new entry while flat -- position state is
        # read from the OMS's confirmed-fill ledger, never tracked locally.
        if not self.is_flat():
            return []

        if pd.isna(curr_atr) or pd.isna(curr_atr_sma) or curr_atr_sma <= 0:
            return []

        # Volatility must be expanding, not contracting -- a breakout
        # printed during a volatility squeeze is exactly the fakeout this
        # filter exists to skip.
        if curr_atr <= curr_atr_sma:
            return []

        close = candle.close
        investment_amount = float(self.config.get("investment_amount") or 10000.0)
        trade_capital = investment_amount * 0.20
        trade_qty = round(trade_capital / close, 6) if close else 0.0
        if trade_qty <= 0:
            return []

        expansion = min(1.0, (curr_atr - curr_atr_sma) / curr_atr_sma)
        confidence = round(min(1.0, 0.5 + 0.5 * expansion), 4)

        signals = []

        if close > channel_high:
            signals.append(SignalEvent(
                strategy_id=self.strategy_id,
                bot_id=self.bot_id,
                symbol=self.symbol,
                side=OrderSide.BUY,
                order_type=OrderType.MARKET,
                confidence=confidence,
                suggested_quantity=trade_qty,
                suggested_price=close,
                take_profit_price=close + curr_atr * self.atr_multiplier,
                stop_loss_price=close - curr_atr * self.atr_multiplier,
            ))

        elif close < channel_low:
            signals.append(SignalEvent(
                strategy_id=self.strategy_id,
                bot_id=self.bot_id,
                symbol=self.symbol,
                side=OrderSide.SELL,
                order_type=OrderType.MARKET,
                confidence=confidence,
                suggested_quantity=trade_qty,
                suggested_price=close,
                take_profit_price=close - curr_atr * self.atr_multiplier,
                stop_loss_price=close + curr_atr * self.atr_multiplier,
            ))

        return signals
