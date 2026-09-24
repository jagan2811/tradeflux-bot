import pytest

from strategies.goal_hunter_strategy import GoalHunterStrategy
from strategies.goal_hunter_trailing_strategy import GoalHunterTrailingStrategy
from strategies.registry import StrategyRegistry
from tests.test_goal_hunter_strategy import feed_uptrend


def make_strategy(cls, **overrides):
    defaults = dict(
        ema_period=5, rsi_period=5, adx_period=3, adx_threshold=5.0,
        macd_fast=2, macd_slow=4, macd_signal=2,
        rsi_overbought=90.0, rsi_oversold=10.0,
        atr_period=3, atr_stop_mult=1.0,
        min_risk_reward=0.1,
    )
    defaults.update(overrides)
    s = cls(strategy_id="GOAL_HUNTER_TRAILING_V1", symbol="BTCUSDT", bot_id=77, **defaults)
    s.config.update({"investment_amount": 10000.0, "leverage": 5.0})
    return s


def test_is_a_goal_hunter_strategy_subclass():
    s = make_strategy(GoalHunterTrailingStrategy)
    assert isinstance(s, GoalHunterStrategy)


def test_default_target_roi_pct_is_a_wide_ceiling_not_10_percent():
    # 100% vs GoalHunterStrategy's own 10% default -- this is the whole
    # point of the variant: the take-profit should sit far away so the
    # bot's trailing stop-loss (bot_configs.trailing_stop_enabled), not a
    # small fixed target, is what actually captures a winning trade.
    s = make_strategy(GoalHunterTrailingStrategy)
    assert s.target_roi_pct == 100.0


def test_target_roi_pct_still_overridable():
    s = make_strategy(GoalHunterTrailingStrategy, target_roi_pct=50.0)
    assert s.target_roi_pct == 50.0


def test_registered_under_its_own_strategy_id():
    s = StrategyRegistry.get_strategy("GOAL_HUNTER_TRAILING_V1", "BTCUSDT", bot_id=1)
    assert isinstance(s, GoalHunterTrailingStrategy)


async def test_uptrend_take_profit_sits_far_beyond_the_fixed_variants():
    """Same entry/ATR-stop math and same market conditions, but the
    trailing variant's ceiling should sit MUCH farther from the signal
    price than GoalHunterStrategy's own fixed target -- confirming the
    override actually reaches the take-profit calculation, not just the
    constructor default."""
    kwargs = dict(
        ema_period=5, rsi_period=5, adx_period=3, adx_threshold=5.0,
        macd_fast=2, macd_slow=4, macd_signal=2,
        rsi_overbought=90.0, rsi_oversold=10.0,
        atr_period=3, atr_stop_mult=1.0, min_risk_reward=0.1,
    )
    fixed = GoalHunterStrategy(strategy_id="GOAL_HUNTER_V1", symbol="BTCUSDT", bot_id=1, **kwargs)
    fixed.config.update({"investment_amount": 10000.0, "leverage": 5.0})
    trailing = GoalHunterTrailingStrategy(strategy_id="GOAL_HUNTER_TRAILING_V1", symbol="BTCUSDT", bot_id=2, **kwargs)
    trailing.config.update({"investment_amount": 10000.0, "leverage": 5.0})

    fixed_signals = await feed_uptrend(fixed)
    trailing_signals = await feed_uptrend(trailing)
    fixed_sig = next(sig for sig in fixed_signals if sig.side.value == "BUY")
    trailing_sig = next(sig for sig in trailing_signals if sig.side.value == "BUY")

    fixed_move_pct = fixed_sig.take_profit_price / fixed_sig.suggested_price - 1
    trailing_move_pct = trailing_sig.take_profit_price / trailing_sig.suggested_price - 1
    assert trailing_move_pct > fixed_move_pct * 5

    # Still re-anchors through OrderManager on fill, same as the fixed
    # variant -- both TP and SL here are percentage moves off the signal
    # close, not absolute levels.
    assert trailing_sig.recompute_exits_after_fill is True
