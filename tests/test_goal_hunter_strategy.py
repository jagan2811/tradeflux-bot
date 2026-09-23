import pytest

from core.config.settings import ROUND_TRIP_TAKER_FEE_PCT
from strategies.goal_hunter_strategy import GoalHunterStrategy


class FakeCandle:
    def __init__(self, symbol, high, low, close):
        self.symbol = symbol
        self.high = high
        self.low = low
        self.close = close


def make_strategy(**overrides):
    defaults = dict(
        ema_period=5, rsi_period=5, adx_period=3, adx_threshold=5.0,
        macd_fast=2, macd_slow=4, macd_signal=2,
        rsi_overbought=90.0, rsi_oversold=10.0,
        atr_period=3, atr_stop_mult=1.0,
        target_roi_pct=10.0, min_risk_reward=0.1,
    )
    defaults.update(overrides)
    s = GoalHunterStrategy(strategy_id="GOAL_HUNTER_V1", symbol="BTCUSDT", bot_id=77, **defaults)
    s.config.update({"investment_amount": 10000.0, "leverage": 5.0})
    return s


async def feed_uptrend(s, start=100.0, step=1.0, candles=40, symbol="BTCUSDT"):
    """
    A downtrend first, then a reversal into an uptrend -- same shape
    ADXTrendStrategy/TrendConfluenceStrategy tests use, since ADX's own
    directional cross needs a prior direction to reverse away from.
    """
    signals = []
    price = start + 40 * step
    for i in range(20):
        signals.extend(await s.process_candle(FakeCandle(symbol, price + 0.3, price - 0.3, price)))
        price -= step
    for i in range(candles):
        signals.extend(await s.process_candle(FakeCandle(symbol, price + 0.3, price - 0.3, price)))
        price += step
    return signals


async def feed_flat(s, price=100.0, candles=40, symbol="BTCUSDT"):
    signals = []
    for _ in range(candles):
        signals.extend(await s.process_candle(FakeCandle(symbol, price + 0.3, price - 0.3, price)))
    return signals


async def test_wrong_symbol_ignored():
    s = make_strategy()
    assert await s.process_candle(FakeCandle("ETHUSDT", 101, 99, 100)) == []


async def test_no_signal_before_enough_history():
    s = make_strategy()
    for _ in range(3):
        signals = await s.process_candle(FakeCandle("BTCUSDT", 101, 99, 100))
        assert signals == []


async def test_sustained_uptrend_eventually_triggers_buy_sized_to_leveraged_target():
    s = make_strategy()
    signals = await feed_uptrend(s)
    assert any(sig.side.value == "BUY" for sig in signals)

    sig = next(sig for sig in signals if sig.side.value == "BUY")
    leverage = s.config["leverage"]
    # +ROUND_TRIP_TAKER_FEE_PCT: the target move must clear round-trip
    # taker fees on top of the leverage-scaled ROI move, so the trade's
    # NET return actually hits target_roi_pct -- see the strategy's own
    # docstring for the derivation.
    target_move_pct = s.target_roi_pct / leverage + ROUND_TRIP_TAKER_FEE_PCT
    expected_tp = sig.suggested_price * (1 + target_move_pct / 100.0)
    assert sig.take_profit_price == pytest.approx(expected_tp, rel=1e-6)

    # Both levels here are a % move off the signal price, not an absolute
    # market level -- OrderManager must re-anchor them to the real fill
    # price rather than use them verbatim (see the strategy's own
    # docstring and SignalEvent.recompute_exits_after_fill).
    assert sig.recompute_exits_after_fill is True

    # Stop must sit below entry, and the reward:risk it implies must clear
    # the configured floor (this scenario used a very loose min_risk_reward,
    # so this is really just checking the ratio was computed, not forced).
    assert sig.stop_loss_price < sig.suggested_price
    stop_distance_pct = (1 - sig.stop_loss_price / sig.suggested_price) * 100.0
    assert target_move_pct / stop_distance_pct >= s.min_risk_reward
    assert 0.0 < sig.confidence <= 1.0


async def test_higher_leverage_shrinks_the_required_price_move():
    """Doubling leverage must halve the LEVERAGE-SCALED portion of the
    price move needed to reach the same target_roi_pct -- this is the
    whole point of reading leverage out of bot_configs every bar instead
    of hardcoding a price target. The round-trip-fee portion is a flat
    addition (see the strategy's own docstring for why it must NOT scale
    with leverage), so it stays identical at both leverages -- only the
    ROI-driven part of the move actually halves."""
    s_5x = make_strategy()
    s_5x.config["leverage"] = 5.0
    signals_5x = await feed_uptrend(s_5x)
    sig_5x = next(sig for sig in signals_5x if sig.side.value == "BUY")
    move_5x = (sig_5x.take_profit_price / sig_5x.suggested_price - 1) * 100.0 - ROUND_TRIP_TAKER_FEE_PCT

    s_10x = make_strategy()
    s_10x.config["leverage"] = 10.0
    signals_10x = await feed_uptrend(s_10x)
    sig_10x = next(sig for sig in signals_10x if sig.side.value == "BUY")
    move_10x = (sig_10x.take_profit_price / sig_10x.suggested_price - 1) * 100.0 - ROUND_TRIP_TAKER_FEE_PCT

    assert move_10x == pytest.approx(move_5x / 2, rel=1e-6)


async def test_flat_market_never_confirms_a_trend():
    s = make_strategy()
    assert await feed_flat(s) == []


async def test_no_entry_while_in_position(monkeypatch):
    s = make_strategy()
    monkeypatch.setattr(s, "is_flat", lambda: False)
    assert await feed_uptrend(s) == []


async def test_rsi_overbought_veto_blocks_an_otherwise_qualifying_uptrend():
    s = make_strategy(rsi_overbought=0.0)
    assert await feed_uptrend(s) == []


async def test_setup_rejected_when_risk_reward_floor_is_unreachable():
    """A min_risk_reward set far above what any real ATR stop could
    satisfy must reject every setup outright -- the ATR-reject-not-cap
    rule: a bad ratio skips the trade, it never tightens the stop."""
    s = make_strategy(min_risk_reward=1000.0)
    assert await feed_uptrend(s) == []


async def test_negative_leverage_produces_no_signal():
    # 0/None fall back to the 5.0 default via the same `or` idiom every
    # other strategy uses for its own config fields -- only an explicit
    # negative value should actually hit the leverage<=0 guard.
    s = make_strategy()
    s.config["leverage"] = -5.0
    assert await feed_uptrend(s) == []


def test_non_positive_target_roi_pct_rejected():
    with pytest.raises(ValueError):
        make_strategy(target_roi_pct=0.0)


def test_non_positive_min_risk_reward_rejected():
    with pytest.raises(ValueError):
        make_strategy(min_risk_reward=-1.0)
