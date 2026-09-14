from collections import deque
from datetime import datetime, timezone
from typing import Optional, List

import pandas as pd
from sqlalchemy import text

from core.models.events import CandleEvent, SignalEvent, MarketTick
from core.models.enums import OrderType, OrderSide
from strategies.base_strategy import BaseStrategy
from features.indicators import TechnicalIndicators
from database.connection import AsyncSessionLocal


class VWAPBounceStrategy(BaseStrategy):
    """
    Intraday mean-reversion off a VWAP touch: unlike VWAPScalpStrategy
    (which enters when price is FAR from VWAP, betting on reversion back
    toward it) or VWAPReversionStrategy (same "far from VWAP" entry, exit
    only at VWAP), this enters when price has just DIPPED THROUGH VWAP
    and is sitting close to it again (within proximity_pct), betting on a
    bounce back through VWAP from here -- i.e. VWAP acting as an
    intraday support/resistance level, not an overextension threshold.

    Entry (both must hold):
      1. Price is within `proximity_pct` of VWAP, on the wrong side of it
         (below VWAP for a BUY, above for a SELL) -- "just crossed and is
         sitting at the level," not "far away from it."
      2. RSI confirms the dip/rise that got it there was real weakness/
         strength (oversold for a BUY, overbought for a SELL), not just
         VWAP being crossed by noise.

    Timeframe (the "missing parameter" the source spec didn't resolve):
    this codebase's WebSocket subscription is account-wide and fixed to
    1-minute candles (market_data/adapters/binance_ws.py's channels), so
    a strategy that wants 5m/15m bars has to build them itself rather
    than assume the engine hands them over -- resubscribing account-wide
    per-strategy isn't how this engine is structured. `timeframe_minutes`
    (default 5, per the spec's "5m/15m") tells this strategy to aggregate
    incoming 1-minute candles into synthetic N-minute OHLCV bars
    internally (see _accumulate_bar) and only evaluate VWAP/RSI/entries
    once a bar closes -- exactly like a real 5m/15m chart, just built
    from 1m ticks rather than requested from the exchange as its own stream.

    TP/SL (the other underspecified pieces -- "0.5-1% move" and "beyond
    the wick" aren't numbers until pinned down):
      - take_profit_price targets the VWAP retest, like VWAPReversionStrategy,
        but CLAMPED into [min_target_pct, max_target_pct] (default
        0.5%-1.0%) instead of used raw: if VWAP is closer than
        min_target_pct away, the target is extended to min_target_pct so
        a trivially small bounce isn't the whole trade; if VWAP is
        farther than max_target_pct away, the target is capped there
        instead of waiting for a full retest that may not come.
      - stop_loss_price sits sl_beyond_wick_pct beyond the LOW (for a
        BUY) or HIGH (for a SELL) of the triggering bar -- "beyond the
        wick" means beyond the actual extreme this dip/rise printed, not
        a distance from the entry/close price the way every other
        strategy's stop works.
    """

    def __init__(
        self,
        strategy_id: str,
        symbol: str,
        bot_id: int = 0,
        timeframe_minutes: int = 5,
        rsi_period: int = 14,
        proximity_pct: float = 0.3,
        rsi_oversold: float = 35.0,
        rsi_overbought: float = 65.0,
        min_target_pct: float = 0.5,
        max_target_pct: float = 1.0,
        sl_beyond_wick_pct: float = 0.5,
    ):
        super().__init__(strategy_id, symbol, bot_id)
        self.timeframe_minutes = timeframe_minutes
        self.rsi_period = rsi_period
        self.proximity_pct = proximity_pct
        self.rsi_oversold = rsi_oversold
        self.rsi_overbought = rsi_overbought
        self.min_target_pct = min_target_pct
        self.max_target_pct = max_target_pct
        self.sl_beyond_wick_pct = sl_beyond_wick_pct

        history_len = rsi_period * 3
        self._closes: deque = deque(maxlen=history_len)

        self._session_date = None
        self._cum_pv = 0.0
        self._cum_volume = 0.0

        # In-progress synthetic N-minute bar being built from 1m candles.
        self._bucket_start: Optional[datetime] = None
        self._bar_open = self._bar_high = self._bar_low = self._bar_close = 0.0
        self._bar_volume = 0.0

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

    def _bucket_for(self, ts: datetime) -> datetime:
        """Floors a timestamp to its timeframe_minutes bucket boundary (UTC)."""
        ts_utc = ts.astimezone(timezone.utc) if ts.tzinfo else ts.replace(tzinfo=timezone.utc)
        epoch_minutes = int(ts_utc.timestamp() // 60)
        bucket_minutes = (epoch_minutes // self.timeframe_minutes) * self.timeframe_minutes
        return datetime.fromtimestamp(bucket_minutes * 60, tz=timezone.utc)

    def _accumulate_bar(self, candle: CandleEvent) -> Optional[CandleEvent]:
        """
        Feeds one 1-minute candle into the in-progress synthetic
        timeframe_minutes bar. Returns the just-closed bar (a CandleEvent)
        the moment a NEW bucket begins -- i.e. exactly once per completed
        N-minute bar, the same cadence a real 5m/15m kline stream would
        deliver -- or None while the current bar is still forming.
        """
        bucket = self._bucket_for(candle.timestamp)

        if self._bucket_start is None:
            self._bucket_start = bucket
            self._bar_open = self._bar_high = self._bar_low = self._bar_close = candle.close
            self._bar_volume = candle.volume
            return None

        if bucket == self._bucket_start:
            self._bar_high = max(self._bar_high, candle.high)
            self._bar_low = min(self._bar_low, candle.low)
            self._bar_close = candle.close
            self._bar_volume += candle.volume
            return None

        # A new bucket has started -- the previous one just closed.
        closed_bar = CandleEvent(
            symbol=candle.symbol,
            interval=f"{self.timeframe_minutes}m_synthetic",
            open=self._bar_open, high=self._bar_high, low=self._bar_low, close=self._bar_close,
            volume=self._bar_volume, is_closed=True, timestamp=self._bucket_start,
        )

        self._bucket_start = bucket
        self._bar_open = self._bar_high = self._bar_low = self._bar_close = candle.close
        self._bar_volume = candle.volume
        return closed_bar

    def _update_vwap(self, bar: CandleEvent) -> float:
        """Same session-anchored running-sum VWAP as VWAPReversionStrategy/
        VWAPScalpStrategy -- resets at each UTC day boundary."""
        candle_date = bar.timestamp.astimezone(timezone.utc).date()

        if self._session_date != candle_date:
            self._session_date = candle_date
            self._cum_pv = 0.0
            self._cum_volume = 0.0

        typical_price = (bar.high + bar.low + bar.close) / 3
        self._cum_pv += typical_price * bar.volume
        self._cum_volume += bar.volume

        if self._cum_volume <= 0:
            return bar.close
        return self._cum_pv / self._cum_volume

    async def process_candle(self, candle: CandleEvent) -> List[SignalEvent]:
        if self.is_paused or candle.symbol != self.symbol:
            return []

        bar = self._accumulate_bar(candle)
        if bar is None:
            return []  # this timeframe_minutes bar hasn't closed yet

        vwap = self._update_vwap(bar)
        self._closes.append(bar.close)

        if len(self._closes) < self.rsi_period + 1:
            return []

        # Only ever propose a new entry while flat -- position state is
        # read from the OMS's confirmed-fill ledger, never tracked locally.
        if not self.is_flat():
            return []

        close = bar.close
        grid_lower = float(self.config.get("grid_lower") or 0.0)
        grid_upper = float(self.config.get("grid_upper") or 1_000_000.0)
        if not (grid_lower <= close <= grid_upper):
            return []
        if vwap <= 0:
            return []

        rsi = TechnicalIndicators.calculate_rsi(pd.Series(list(self._closes)), self.rsi_period).iloc[-1]
        if pd.isna(rsi):
            return []

        proximity_pct_actual = abs(close - vwap) / vwap * 100.0
        within_proximity = proximity_pct_actual <= self.proximity_pct

        investment_amount = float(self.config.get("investment_amount") or 10000.0)
        trade_capital = investment_amount * 0.20
        trade_qty = round(trade_capital / close, 6) if close else 0.0
        if trade_qty <= 0:
            return []

        signals = []

        if close < vwap and within_proximity and rsi <= self.rsi_oversold:
            take_profit_price = self._clamp_target(entry=close, raw_target=vwap, is_long=True)
            stop_loss_price = bar.low * (1 - self.sl_beyond_wick_pct / 100.0)
            rsi_extremity = min(1.0, max(0.0, (self.rsi_oversold - rsi) / self.rsi_oversold))
            proximity_extremity = min(1.0, max(0.0, (self.proximity_pct - proximity_pct_actual) / self.proximity_pct))
            confidence = round(min(1.0, 0.5 + 0.3 * rsi_extremity + 0.2 * proximity_extremity), 4)
            signals.append(SignalEvent(
                strategy_id=self.strategy_id,
                bot_id=self.bot_id,
                symbol=self.symbol,
                side=OrderSide.BUY,
                order_type=OrderType.MARKET,
                confidence=confidence,
                suggested_quantity=trade_qty,
                suggested_price=close,
                take_profit_price=take_profit_price,
                stop_loss_price=stop_loss_price,
            ))

        elif close > vwap and within_proximity and rsi >= self.rsi_overbought:
            take_profit_price = self._clamp_target(entry=close, raw_target=vwap, is_long=False)
            stop_loss_price = bar.high * (1 + self.sl_beyond_wick_pct / 100.0)
            rsi_extremity = min(1.0, max(0.0, (rsi - self.rsi_overbought) / (100.0 - self.rsi_overbought)))
            proximity_extremity = min(1.0, max(0.0, (self.proximity_pct - proximity_pct_actual) / self.proximity_pct))
            confidence = round(min(1.0, 0.5 + 0.3 * rsi_extremity + 0.2 * proximity_extremity), 4)
            signals.append(SignalEvent(
                strategy_id=self.strategy_id,
                bot_id=self.bot_id,
                symbol=self.symbol,
                side=OrderSide.SELL,
                order_type=OrderType.MARKET,
                confidence=confidence,
                suggested_quantity=trade_qty,
                suggested_price=close,
                take_profit_price=take_profit_price,
                stop_loss_price=stop_loss_price,
            ))

        return signals

    def _clamp_target(self, entry: float, raw_target: float, is_long: bool) -> float:
        """
        Clamps a VWAP-retest target into [min_target_pct, max_target_pct]
        away from entry -- "TP at VWAP retest (0.5-1% move)" is a bounded
        range, not a literal instruction to always use VWAP verbatim: a
        VWAP sitting closer than min_target_pct would make for a trivially
        small win, and one sitting farther than max_target_pct means
        waiting for a retest that may never come instead of banking the
        capped, still-solid move.
        """
        move_pct = abs(raw_target - entry) / entry * 100.0
        clamped_pct = min(max(move_pct, self.min_target_pct), self.max_target_pct)
        return entry * (1 + clamped_pct / 100.0) if is_long else entry * (1 - clamped_pct / 100.0)
