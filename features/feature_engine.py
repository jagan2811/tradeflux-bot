from core.models.events import MarketTick, CandleEvent, SignalEvent
from strategies.registry import StrategyRegistry
from core.logging import setup_logger

logger = setup_logger("FeatureEngine")

class FeatureEngine:
    """
    Acts as the middleware between raw market data and strategy logic.
    Routes data to registered strategies and collects generated signals.
    """
    def __init__(self, active_strategies: list):
        self.strategies = active_strategies

    async def process_candle(self, candle: CandleEvent) -> list[SignalEvent]:
        signals = []
        for strategy in self.strategies:
            if strategy.symbol == candle.symbol:
                try:
                    returned = await strategy.process_candle(candle)
                    if returned:
                        signals.extend(returned)
                except Exception as e:
                    logger.error(f"Error evaluating {strategy.strategy_id} on {candle.symbol}: {e}")
        return signals