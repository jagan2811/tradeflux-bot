"""
Every strategy Create Bot accepts must be one the trading engine can run.
GOAL_HUNTER_TRAILING_V1 was offered by the API and dashboard but missing
from the engine's own strategy list: its bots showed Running while the
engine skipped them as unknown every 30 s, so nothing traded.
"""
import pytest

from apps.api.api_server import _STRATEGY_PARAM_FIELDS
from apps.worker.trading_engine import STRATEGY_CLASSES, build_strategy
from strategies.registry import StrategyRegistry


@pytest.mark.parametrize("strategy_id", sorted(_STRATEGY_PARAM_FIELDS))
def test_every_create_bot_strategy_loads_in_the_engine(strategy_id):
    assert strategy_id in STRATEGY_CLASSES
    row = {"id": 990501, "symbol": "BTCUSDT", "strategy_id": strategy_id, "strategy_params": {}}
    strategy = build_strategy(row)
    assert strategy is not None
    assert strategy.strategy_id == strategy_id and strategy.bot_id == 990501


def test_the_engine_runs_exactly_the_registry():
    assert STRATEGY_CLASSES is StrategyRegistry.classes()


def test_a_trailing_goal_hunter_bot_loads_with_its_create_bot_params():
    row = {"id": 990502, "symbol": "ETHUSDT", "strategy_id": "GOAL_HUNTER_TRAILING_V1",
           "strategy_params": {"target_roi_pct": 100, "min_risk_reward": 1.5, "unknown_key": 1}}
    strategy = build_strategy(row)
    assert strategy is not None and type(strategy).__name__ == "GoalHunterTrailingStrategy"
