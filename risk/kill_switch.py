from core.logging import setup_logger
from execution.brokers.binance_rest import BinanceRestClient

logger = setup_logger("KillSwitch")

class EmergencyKillSwitch:
    """
    Global safety mechanism designed to halt all automated trading operations 
    and liquidate or cancel pending exposure when triggered.
    """
    def __init__(self, rest_client: BinanceRestClient):
        self.client = rest_client
        self.is_active = False

    async def trigger_emergency_stop(self, symbols: list[str]):
        """Activates the kill switch and cancels all open orders for provided symbols."""
        logger.critical("EMERGENCY KILL SWITCH TRIGGERED")
        self.is_active = True
        
        for sym in symbols:
            try:
                await self.client.cancel_all_orders(sym)
                logger.info(f"Successfully canceled all open orders for {sym}")
            except Exception as e:
                logger.error(f"Failed to cancel open orders for {sym}: {e}")

    def reset(self):
        """Deactivates the kill switch, allowing normal trading to resume."""
        logger.warning("Emergency Kill Switch has been RESET. Trading allowed.")
        self.is_active = False