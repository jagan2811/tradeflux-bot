"""
Goal Hunter's entry rule (strategies/goal_hunter_strategy.py) evaluated over
a whole candle series at once.

Calling GoalHunterStrategy.process_candle for every minute of every coin
would take hours for a year of history; this computes the same indicators
with the same TechnicalIndicators functions over the full series instead.
The one difference: live recomputes them over its last 150 candles, so its
EMA-50 is seeded 150 bars back rather than at the start of history -- a
weight of about 0.3% on the seed, which can flip a signal that sits exactly
on a threshold. parity_check() measures the agreement against the real
class on real candles; tests/test_backtest.py holds it above 99%.

Gaps: live's candle buffer simply doesn't receive a missed candle, so the
indicators here run over each coin's own received candles (NaN bars
dropped) and are scattered back onto the grid.
"""
import asyncio
from dataclasses import dataclass, fields
from datetime import datetime, timezone
from typing import Dict, List, Optional

import numpy as np
import pandas as pd

from core.config.settings import ROUND_TRIP_TAKER_FEE_PCT
from core.models.enums import OrderSide
from core.models.events import CandleEvent
from features.indicators import TechnicalIndicators


@dataclass(frozen=True)
class GoalHunterParams:
    """The strategy's constructor arguments; defaults are what every live
    bot runs (bots.strategy_params)."""
    ema_period: int = 50
    rsi_period: int = 14
    adx_period: int = 14
    adx_threshold: float = 25.0
    macd_fast: int = 12
    macd_slow: int = 26
    macd_signal: int = 9
    rsi_overbought: float = 70.0
    rsi_oversold: float = 30.0
    atr_period: int = 14
    atr_stop_mult: float = 1.5
    target_roi_pct: float = 10.0
    min_risk_reward: float = 1.5

    @classmethod
    def from_dict(cls, values: Optional[dict]) -> "GoalHunterParams":
        known = {f.name for f in fields(cls)}
        return cls(**{k: v for k, v in (values or {}).items() if k in known})

    @property
    def min_history(self) -> int:
        """Candles the live strategy needs before it evaluates at all."""
        return max(self.ema_period, self.macd_slow + self.macd_signal, self.adx_period * 2,
                   self.atr_period, self.rsi_period) + 1


@dataclass
class Signals:
    """Per-bar entry signals for one coin, aligned to the input arrays.
    side: +1 long, -1 short, 0 none. take_profit_pct / stop_loss_pct: how
    far from the signal price the strategy puts its take-profit and its
    (ATR-based) stop, in % of price -- re-anchored on the real entry after
    the fill, as live does (recompute_exits_after_fill)."""
    side: np.ndarray
    confidence: np.ndarray
    take_profit_pct: np.ndarray
    stop_loss_pct: Optional[np.ndarray] = None


def target_move_pct(params: GoalHunterParams, leverage: float) -> float:
    """The take-profit distance in % of price (10% on margin at 20x, plus
    the round-trip fee): 0.58% for the live bots."""
    return params.target_roi_pct / leverage + ROUND_TRIP_TAKER_FEE_PCT


def _compute_compact(high: np.ndarray, low: np.ndarray, close: np.ndarray,
                     params: GoalHunterParams, leverage: float) -> Signals:
    n = len(close)
    side = np.zeros(n, dtype=np.int8)
    confidence = np.zeros(n, dtype=np.float64)
    target = target_move_pct(params, leverage)
    take_profit = np.full(n, target, dtype=np.float64)
    stop_loss = np.full(n, np.nan)
    if n < params.min_history or leverage <= 0:
        return Signals(side, confidence, take_profit, stop_loss)

    h, l, c = pd.Series(high), pd.Series(low), pd.Series(close)
    trend_ema = TechnicalIndicators.calculate_ema(c, params.ema_period).to_numpy()
    _, _, macd_hist = TechnicalIndicators.calculate_macd(c, params.macd_fast, params.macd_slow, params.macd_signal)
    macd_hist = macd_hist.to_numpy()
    adx, _, _ = TechnicalIndicators.calculate_adx(h, l, c, params.adx_period)
    adx = adx.to_numpy()
    rsi = TechnicalIndicators.calculate_rsi(c, params.rsi_period).to_numpy()
    atr = TechnicalIndicators.calculate_atr(h, l, c, params.atr_period).to_numpy()

    with np.errstate(invalid="ignore", divide="ignore"):
        stop_distance = atr / close * 100.0 * params.atr_stop_mult
        risk_reward = target / stop_distance
        valid = (
            (np.arange(n) >= params.min_history - 1)
            & ~np.isnan(trend_ema) & ~np.isnan(macd_hist) & ~np.isnan(adx) & ~np.isnan(rsi) & ~np.isnan(atr)
            & (close > 0) & (atr > 0) & (stop_distance > 0)
            & (risk_reward >= params.min_risk_reward)
        )
        strong = adx >= params.adx_threshold
        bullish = valid & strong & (close > trend_ema) & (macd_hist > 0) & (rsi < params.rsi_overbought)
        bearish = valid & strong & (close < trend_ema) & (macd_hist < 0) & (rsi > params.rsi_oversold)

        adx_extremity = np.clip((adx - params.adx_threshold) / params.adx_threshold, 0.0, 1.0)
        rr_extremity = np.clip((risk_reward - params.min_risk_reward) / params.min_risk_reward, 0.0, 1.0)
        conf = np.round(np.minimum(1.0, 0.5 + 0.25 * adx_extremity + 0.25 * rr_extremity), 4)

    side[bullish] = 1
    side[bearish & ~bullish] = -1
    confidence[side != 0] = conf[side != 0]
    stop_loss[side != 0] = stop_distance[side != 0]
    return Signals(side, confidence, take_profit, stop_loss)


def compute_signals(high: np.ndarray, low: np.ndarray, close: np.ndarray,
                    params: GoalHunterParams = GoalHunterParams(), leverage: float = 20.0) -> Signals:
    """Entry signals for one coin. NaN bars (no candle that minute) never
    signal and don't enter the indicators, as live never receives them."""
    present = ~np.isnan(close)
    if present.all():
        return _compute_compact(high, low, close, params, leverage)
    compact = _compute_compact(high[present], low[present], close[present], params, leverage)
    n = len(close)
    out = Signals(np.zeros(n, dtype=np.int8), np.zeros(n), np.full(n, target_move_pct(params, leverage)), np.full(n, np.nan))
    out.side[present] = compact.side
    out.confidence[present] = compact.confidence
    out.stop_loss_pct[present] = compact.stop_loss_pct
    return out


def parity_check(open_: np.ndarray, high: np.ndarray, low: np.ndarray, close: np.ndarray, times_ms: np.ndarray,
                 symbol: str, params: GoalHunterParams = GoalHunterParams(), leverage: float = 20.0) -> Dict:
    """
    Runs the real GoalHunterStrategy over the candles, bar by bar, and
    compares its signals with compute_signals(). Returns the share of bars
    where both agree on side and (when signalling) confidence to 3 decimals,
    plus the mismatching bar indices.
    """
    from strategies.goal_hunter_strategy import GoalHunterStrategy

    strategy = GoalHunterStrategy("GOAL_HUNTER_V1", symbol, 0, **params.__dict__)
    strategy.config = {"investment_amount": 10000.0, "leverage": leverage}
    fast = compute_signals(high, low, close, params, leverage)

    async def replay() -> List[int]:
        live_side = []
        for i in range(len(close)):
            candle = CandleEvent(
                symbol=symbol, interval="1m", open=float(open_[i]), high=float(high[i]), low=float(low[i]),
                close=float(close[i]), volume=0.0, is_closed=True,
                timestamp=datetime.fromtimestamp(times_ms[i] / 1000, tz=timezone.utc).replace(tzinfo=None),
            )
            signals = await strategy.process_candle(candle)
            if signals:
                s = signals[0]
                live_side.append((1 if s.side == OrderSide.BUY else -1, s.confidence))
            else:
                live_side.append((0, 0.0))
        return live_side

    live = asyncio.run(replay())
    mismatches = [
        i for i, (side, conf) in enumerate(live)
        if side != fast.side[i] or (side != 0 and abs(conf - fast.confidence[i]) > 1e-3)
    ]
    signalling = sum(1 for side, _ in live if side != 0)
    return {
        "bars": len(live),
        "live_signals": signalling,
        "fast_signals": int((fast.side != 0).sum()),
        "agreement": 1.0 - len(mismatches) / len(live) if live else 1.0,
        "mismatches": mismatches,
    }
