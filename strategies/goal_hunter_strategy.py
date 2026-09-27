from collections import deque
from typing import Optional, List

import pandas as pd
from sqlalchemy import text

from core.config.settings import ROUND_TRIP_TAKER_FEE_PCT
from core.models.events import CandleEvent, SignalEvent, MarketTick
from core.models.enums import OrderType, OrderSide
from strategies.base_strategy import BaseStrategy
from features.indicators import TechnicalIndicators
from database.connection import AsyncSessionLocal


class GoalHunterStrategy(BaseStrategy):
    """
    Built for the dashboard's Goal Board (a 60-trade / 10%-per-trade
    compounding schedule): sizes its take-profit to the price move that
    actually returns `target_roi_pct` NET of round-trip taker fees on
    MARGIN at this bot's configured leverage, then only takes the trade
    if the reward that implies still clears `min_risk_reward` against an
    ATR-based stop.

    Why leverage has to be in the target math: PnL on margin is
    price_move_pct * leverage, not price_move_pct itself -- a 10% ROI
    target at 5x leverage needs only a 2% price move, at 10x only 1%.
    `target_move_pct = target_roi_pct / leverage` is that conversion; it
    is computed fresh every bar because bot_configs.leverage can change
    without this strategy being recreated.

    Why the fee term is added on top: entry + exit each pay
    core.config.settings.TAKER_FEE_PCT of NOTIONAL, which as a fraction
    of MARGIN is that fee times leverage (margin = notional / leverage).
    A price move of exactly target_roi_pct/leverage nets out to
    target_roi_pct MINUS 2*TAKER_FEE_PCT*leverage on margin once fees are
    paid -- short of the advertised target by an amount that grows with
    leverage. Adding ROUND_TRIP_TAKER_FEE_PCT (already in the same
    percent units as target_move_pct, so it's a flat addition, not
    leverage-scaled) to the price-move target exactly cancels that
    leverage-scaled fee drag: the trade now needs to move far enough to
    pay both taker fees AND still clear target_roi_pct net. Before this,
    a bot advertising (and the Goal Board tracking) "10% per trade" was
    actually promising 10% gross, overstating the real return by more at
    higher leverage.

    Entry gate is the same four-way confluence CONFLUENCE_V1 uses (trend
    EMA + MACD histogram + ADX strength + RSI-not-overextended) --
    deliberately conservative, since a trade sized to a full leveraged
    10% target needs a real, strong directional move to have any chance
    of reaching it before reversing.

    Stop placement follows the ATR-reject-not-cap philosophy learned the
    hard way on VWAPBounceStrategy: if the ATR-based stop distance makes
    the reward:risk ratio worse than `min_risk_reward`, the setup is
    REJECTED outright rather than the stop being tightened inward (which
    would just move the stop inside the noise it's meant to survive).

    Both signals set recompute_exits_after_fill=True: every level here is
    computed as a PERCENTAGE move off `close` (the pre-trade candle
    close), not an absolute market level, so OrderManager re-derives the
    same percentage move against the position's real avg_entry_price
    once the MARKET entry actually fills -- otherwise a slippage gap
    between signal and fill can leave the take-profit on the wrong side
    of the real entry (confirmed live: a 4.1% gap did exactly that,
    producing an instant $22.55 loss on what was sized as a winning
    trade). See SignalEvent.recompute_exits_after_fill's own docstring.

    Honesty check this class does NOT try to paper over: reaching
    `target_roi_pct` on a winning trade doesn't make winning guaranteed.
    60 wins in a row with zero losses is not a realistic trading outcome
    for any strategy -- the Goal Board is a target curve to benchmark
    equity against, not a promise this (or any) strategy fulfills
    mechanically. What this strategy controls is the SIZE of a win when
    one happens; it does not and cannot control win rate.
    """

    def __init__(
        self,
        strategy_id: str,
        symbol: str,
        bot_id: int = 0,
        ema_period: int = 50,
        rsi_period: int = 14,
        adx_period: int = 14,
        adx_threshold: float = 25.0,
        macd_fast: int = 12,
        macd_slow: int = 26,
        macd_signal: int = 9,
        rsi_overbought: float = 70.0,
        rsi_oversold: float = 30.0,
        atr_period: int = 14,
        atr_stop_mult: float = 1.5,
        target_roi_pct: float = 10.0,
        min_risk_reward: float = 1.5,
    ):
        super().__init__(strategy_id, symbol, bot_id)
        if target_roi_pct <= 0:
            raise ValueError("target_roi_pct must be > 0")
        if min_risk_reward <= 0:
            raise ValueError("min_risk_reward must be > 0")

        self.ema_period = ema_period
        self.rsi_period = rsi_period
        self.adx_period = adx_period
        self.adx_threshold = adx_threshold
        self.macd_fast = macd_fast
        self.macd_slow = macd_slow
        self.macd_signal = macd_signal
        self.rsi_overbought = rsi_overbought
        self.rsi_oversold = rsi_oversold
        self.atr_period = atr_period
        self.atr_stop_mult = atr_stop_mult
        self.target_roi_pct = target_roi_pct
        self.min_risk_reward = min_risk_reward

        history_len = max(ema_period, macd_slow + macd_signal, adx_period * 2, atr_period, rsi_period) * 3
        self._highs: deque = deque(maxlen=history_len)
        self._lows: deque = deque(maxlen=history_len)
        self._closes: deque = deque(maxlen=history_len)

        # Defaults, overwritten by refresh_config() from bot_configs.
        # leverage mirrors bot_configs.leverage's own default (5.0) --
        # see database/models/bot_config.py.
        self.config = {"investment_amount": 10000.0, "leverage": 5.0}

    async def on_tick(self, tick: MarketTick) -> Optional[SignalEvent]:
        """Tick-based trading not implemented for this strategy."""
        return None

    async def refresh_config(self):
        """Fetches the latest user constraints (investment_amount, leverage) from the DB."""
        async with AsyncSessionLocal() as session:
            result = await session.execute(
                text("SELECT * FROM bot_configs WHERE bot_id = :bot_id"),
                {"bot_id": self.bot_id},
            )
            row = result.mappings().fetchone()
            if row:
                self.config = dict(row)

    async def warm_up(self, candles: List[CandleEvent]) -> None:
        # Indicators are recomputed from these buffers on every live bar,
        # so filling them is all a warm-up needs.
        for candle in candles:
            if candle.symbol == self.symbol:
                self._highs.append(candle.high)
                self._lows.append(candle.low)
                self._closes.append(candle.close)

    async def process_candle(self, candle: CandleEvent) -> List[SignalEvent]:
        if self.is_paused or candle.symbol != self.symbol:
            return []

        self._highs.append(candle.high)
        self._lows.append(candle.low)
        self._closes.append(candle.close)

        min_len = max(self.ema_period, self.macd_slow + self.macd_signal, self.adx_period * 2, self.atr_period, self.rsi_period) + 1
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
        atr_val = TechnicalIndicators.calculate_atr(highs, lows, closes, self.atr_period).iloc[-1]

        if pd.isna(trend_ema) or pd.isna(macd_hist_val) or pd.isna(adx_val) or pd.isna(rsi_val) or pd.isna(atr_val):
            return []

        close = candle.close
        if close <= 0 or atr_val <= 0:
            return []

        leverage = float(self.config.get("leverage") or 5.0)
        if leverage <= 0:
            return []

        # The price move a winning trade actually needs -- see class
        # docstring for why leverage divides in here, and why the fee
        # term is a flat addition rather than also being divided by
        # leverage.
        target_move_pct = self.target_roi_pct / leverage + ROUND_TRIP_TAKER_FEE_PCT
        stop_distance_pct = (atr_val / close * 100.0) * self.atr_stop_mult
        if stop_distance_pct <= 0:
            return []

        # Reject rather than tighten -- see class docstring.
        if target_move_pct / stop_distance_pct < self.min_risk_reward:
            return []

        trend_strong = adx_val >= self.adx_threshold
        bullish = trend_strong and close > trend_ema and macd_hist_val > 0 and rsi_val < self.rsi_overbought
        bearish = trend_strong and close < trend_ema and macd_hist_val < 0 and rsi_val > self.rsi_oversold
        if not (bullish or bearish):
            return []

        investment_amount = float(self.config.get("investment_amount") or 10000.0)
        trade_capital = investment_amount * 0.20
        trade_qty = round(trade_capital / close, 6) if close else 0.0
        if trade_qty <= 0:
            return []

        risk_reward = target_move_pct / stop_distance_pct
        adx_extremity = min(1.0, max(0.0, (adx_val - self.adx_threshold) / self.adx_threshold))
        rr_extremity = min(1.0, max(0.0, (risk_reward - self.min_risk_reward) / self.min_risk_reward))
        confidence = round(min(1.0, 0.5 + 0.25 * adx_extremity + 0.25 * rr_extremity), 4)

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
                take_profit_price=close * (1 + target_move_pct / 100.0),
                stop_loss_price=close * (1 - stop_distance_pct / 100.0),
                recompute_exits_after_fill=True,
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
                take_profit_price=close * (1 - target_move_pct / 100.0),
                stop_loss_price=close * (1 + stop_distance_pct / 100.0),
                recompute_exits_after_fill=True,
            ))

        return signals
