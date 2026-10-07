from typing import Dict, Type, Optional
from strategies.base_strategy import BaseStrategy
from strategies.trend_strategy import EMACrossStrategy
from strategies.scalping_strategy import ScalpingStrategy
from strategies.grid_strategy import GridStrategy
from strategies.bollinger_strategy import BollingerBandsStrategy
from strategies.macd_strategy import MACDCrossStrategy
from strategies.vwap_strategy import VWAPReversionStrategy
from strategies.vwap_scalp_strategy import VWAPScalpStrategy
from strategies.vwap_bounce_strategy import VWAPBounceStrategy
from strategies.adx_strategy import ADXTrendStrategy
from strategies.volume_breakout_strategy import VolumeBreakoutStrategy
from strategies.atr_breakout_strategy import ATRBreakoutStrategy
from strategies.confluence_strategy import TrendConfluenceStrategy
from strategies.goal_hunter_strategy import GoalHunterStrategy
from strategies.goal_hunter_trailing_strategy import GoalHunterTrailingStrategy
from core.exceptions import ConfigurationError


class StrategyRegistry:
    """Registry pattern to dynamically load and instantiate strategies by name."""

    _strategies: Dict[str, Type[BaseStrategy]] = {
        "EMA_CROSS_V1":            EMACrossStrategy,
        "SCALPER_PRO_V1":          ScalpingStrategy,
        "GRID_V1":                 GridStrategy,
        "BOLLINGER_V1":            BollingerBandsStrategy,
        "MACD_CROSS_V1":           MACDCrossStrategy,
        "VWAP_REVERSION_V1":       VWAPReversionStrategy,
        "VWAP_SCALP_V1":           VWAPScalpStrategy,
        "VWAP_BOUNCE_V1":          VWAPBounceStrategy,
        "ADX_TREND_V1":            ADXTrendStrategy,
        "VOLUME_BREAKOUT_V1":      VolumeBreakoutStrategy,
        "ATR_BREAKOUT_V1":         ATRBreakoutStrategy,
        "CONFLUENCE_V1":           TrendConfluenceStrategy,
        "GOAL_HUNTER_V1":          GoalHunterStrategy,
        "GOAL_HUNTER_TRAILING_V1": GoalHunterTrailingStrategy,
    }

    @classmethod
    def classes(cls) -> Dict[str, Type[BaseStrategy]]:
        """strategy_id -> class for every registered strategy (the live mapping,
        so a later register() is seen too)."""
        return cls._strategies

    @classmethod
    def register(cls, name: str, strategy_class: Type[BaseStrategy]):
        """Dynamically register a new strategy at runtime."""
        cls._strategies[name] = strategy_class

    @classmethod
    def get_strategy(cls, name: str, symbol: str, **kwargs) -> BaseStrategy:
        strategy_class = cls._strategies.get(name)
        if not strategy_class:
            available = ", ".join(cls._strategies.keys())
            raise ConfigurationError(
                f"Strategy '{name}' not found in registry. Available: {available}"
            )
        return strategy_class(strategy_id=name, symbol=symbol, **kwargs)

    @classmethod
    def list_strategies(cls) -> list[str]:
        """Returns all registered strategy names."""
        return list(cls._strategies.keys())