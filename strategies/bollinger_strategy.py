from collections import deque
from typing import Optional, List

import pandas as pd
from sqlalchemy import text

from core.models.events import CandleEvent, SignalEvent, MarketTick
from core.models.enums import OrderType, OrderSide
from strategies.base_strategy import BaseStrategy
from features.indicators import TechnicalIndicators
from database.connection import AsyncSessionLocal


class BollingerBandsStrategy(BaseStrategy):
    """
    Mean-reversion on Bollinger Bands: an SMA envelope widened by rolling
    standard deviation, so "how far is too far" adapts to the symbol's own
    recent volatility instead of a fixed percentage.

    BUY  when a candle closes below the lower band (oversold) -- betting
         price reverts back up toward the middle band.
    SELL when a candle closes above the upper band (overbought) -- betting
         price reverts back down toward the middle band.

    Unlike EMACrossStrategy/ScalpingStrategy (which leave the exit to the
    bot's configured stop_loss_pct/take_profit_pct), the take-profit here
    is the middle band itself -- reversion to the mean *is* this
    strategy's thesis, so that's what "the trade worked" actually means,
    the same way GridStrategy's take-profit is the top of its own grid
    cell rather than a flat percentage. Stop-loss stays a plain
    percentage from the bot's config, same convention every strategy uses.
    """

    def __init__(
        self,
        strategy_id: str,
        symbol: str,
        bot_id: int = 0,
        period: int = 20,
        num_std: float = 2.0,
    ):
        super().__init__(strategy_id, symbol, bot_id)
        self.period = period
        self.num_std = num_std
        # 3x the period gives the rolling mean/std enough history to settle.
        self._closes: deque = deque(maxlen=max(period * 3, 50))

        self.config = {
            "grid_lower": 25000.0,
            "grid_upper": 45000.0,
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

    async def process_candle(self, candle: CandleEvent) -> List[SignalEvent]:
        if self.is_paused or candle.symbol != self.symbol:
            return []

        self._closes.append(candle.close)
        if len(self._closes) < self.period:
            return []

        # Only ever propose a new entry while flat -- position state is
        # read from the OMS's confirmed-fill ledger, never tracked locally.
        if not self.is_flat():
            return []

        # CONSTRAINT CHECK: halt if price breaches the user's grid zone
        # (the same generic tradeable-range field every strategy respects,
        # not specific to GridStrategy despite the column's name).
        if not (self.config["grid_lower"] <= candle.close <= self.config["grid_upper"]):
            return []

        closes = pd.Series(list(self._closes))
        middle, upper, lower = TechnicalIndicators.calculate_bollinger_bands(closes, self.period, self.num_std)
        mid_band, upper_band, lower_band = middle.iloc[-1], upper.iloc[-1], lower.iloc[-1]

        if pd.isna(mid_band) or pd.isna(upper_band) or pd.isna(lower_band):
            return []  # not enough history yet for std() to have settled

        band_width = upper_band - lower_band
        if band_width <= 0:
            return []  # flat/zero volatility -- no meaningful band to trade against

        close = candle.close
        investment_amount = float(self.config.get("investment_amount") or 10000.0)
        sl_pct = float(self.config.get("stop_loss_pct") or 5.0) / 100.0

        # Same sizing convention as EMACrossStrategy/ScalpingStrategy: 20%
        # of investment_amount, sized off current price.
        trade_capital = investment_amount * 0.20
        trade_qty = round(trade_capital / close, 6) if close else 0.0
        if trade_qty <= 0:
            return []

        signals = []

        if close < lower_band:
            # How far below the band, relative to the band's own width --
            # a close that's barely under the lower band sits near 0.5
            # confidence, one deep in oversold territory approaches 1.0.
            extremity = min(1.0, (lower_band - close) / band_width)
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
                take_profit_price=mid_band,
                stop_loss_price=close * (1 - sl_pct),
            ))

        elif close > upper_band:
            extremity = min(1.0, (close - upper_band) / band_width)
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
                take_profit_price=mid_band,
                stop_loss_price=close * (1 + sl_pct),
            ))

        return signals
