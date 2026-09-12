from collections import deque
from typing import Optional, List

import pandas as pd
from sqlalchemy import text

from core.models.events import CandleEvent, SignalEvent, MarketTick
from core.models.enums import OrderType, OrderSide
from strategies.base_strategy import BaseStrategy
from features.indicators import TechnicalIndicators
from database.connection import AsyncSessionLocal


class TrendConfluenceStrategy(BaseStrategy):
    """
    Multi-indicator confluence: rather than trading any single indicator's
    signal in isolation, this requires trend direction (EMA), momentum
    (MACD histogram), and trend strength (ADX) to all agree before
    entering -- RSI is used only as a late-stage veto against chasing an
    already-overextended move, not as a trigger on its own.

    BUY  requires ALL of: close above the trend EMA, MACD histogram > 0,
         ADX above `adx_threshold`, RSI below `rsi_overbought`.
    SELL requires the mirror image of all four.

    This is deliberately more conservative (fewer trades) than any one of
    its component strategies alone -- the four-way AND is the point.
    """

    def __init__(
        self,
        strategy_id: str,
        symbol: str,
        bot_id: int = 0,
        ema_period: int = 50,
        rsi_period: int = 14,
        adx_period: int = 14,
        adx_threshold: float = 20.0,
        macd_fast: int = 12,
        macd_slow: int = 26,
        macd_signal: int = 9,
        rsi_overbought: float = 70.0,
        rsi_oversold: float = 30.0,
    ):
        super().__init__(strategy_id, symbol, bot_id)
        self.ema_period = ema_period
        self.rsi_period = rsi_period
        self.adx_period = adx_period
        self.adx_threshold = adx_threshold
        self.macd_fast = macd_fast
        self.macd_slow = macd_slow
        self.macd_signal = macd_signal
        self.rsi_overbought = rsi_overbought
        self.rsi_oversold = rsi_oversold

        history_len = max(ema_period, macd_slow + macd_signal, adx_period * 2, rsi_period) * 3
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

        min_len = max(self.ema_period, self.macd_slow + self.macd_signal, self.adx_period * 2, self.rsi_period) + 1
        if len(self._closes) < min_len:
            return []

        # Only ever propose a new entry while flat -- position state is
        # read from the OMS's confirmed-fill ledger, never tracked locally.
        if not self.is_flat():
            return []

        highs = pd.Series(list(self._highs))
        lows = pd.Series(list(self._lows))
        closes = pd.Series(list(self._closes))

        trend_ema = TechnicalIndicators.calculate_ema(closes, self.ema_period).iloc[-1]
        _, _, macd_hist = TechnicalIndicators.calculate_macd(closes, self.macd_fast, self.macd_slow, self.macd_signal)
        macd_hist_val = macd_hist.iloc[-1]
        adx, _, _ = TechnicalIndicators.calculate_adx(highs, lows, closes, self.adx_period)
        adx_val = adx.iloc[-1]
        rsi_val = TechnicalIndicators.calculate_rsi(closes, self.rsi_period).iloc[-1]

        if pd.isna(trend_ema) or pd.isna(macd_hist_val) or pd.isna(adx_val) or pd.isna(rsi_val):
            return []

        close = candle.close
        investment_amount = float(self.config.get("investment_amount") or 10000.0)
        trade_capital = investment_amount * 0.20
        trade_qty = round(trade_capital / close, 6) if close else 0.0
        if trade_qty <= 0:
            return []

        trend_strong = adx_val >= self.adx_threshold
        bullish = trend_strong and close > trend_ema and macd_hist_val > 0 and rsi_val < self.rsi_overbought
        bearish = trend_strong and close < trend_ema and macd_hist_val < 0 and rsi_val > self.rsi_oversold

        # Confidence anchors on how far ADX sits above its own threshold --
        # the clearest continuous signal among the four gates -- rather
        # than a binary pass/fail, so a barely-qualifying confluence still
        # reads as less confident than a decisive one.
        confidence = round(min(1.0, 0.6 + 0.4 * min(1.0, (adx_val - self.adx_threshold) / self.adx_threshold)), 4) \
            if trend_strong else 0.0

        signals = []

        if bullish:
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

        elif bearish:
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
