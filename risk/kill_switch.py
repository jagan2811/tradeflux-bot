import asyncio
from typing import Optional

from core.logging import setup_logger
from core.alerting import send_alert
from core.models.enums import ExitReason
from execution.brokers.base import BrokerClient

logger = setup_logger("KillSwitch")

class EmergencyKillSwitch:
    """
    Global safety mechanism designed to halt all automated trading operations
    and cancel pending exposure + flatten open positions when triggered.
    """
    def __init__(self, rest_client: BrokerClient):
        self.client = rest_client
        self.is_active = False
        self._order_manager = None  # attached post-construction; see attach_order_manager

    def attach_order_manager(self, order_manager) -> None:
        """
        Late-bound to break the constructor cycle EmergencyKillSwitch ->
        OrderManager -> RiskManager -> EmergencyKillSwitch. Must be called
        once during engine startup before trigger_emergency_stop can
        actually flatten positions (without it, it still cancels open
        orders, but logs a warning instead of flattening).
        """
        self._order_manager = order_manager

    async def trigger_emergency_stop(self, symbols: list[str]):
        """Activates the kill switch, cancels all open orders, and flattens open positions."""
        logger.critical("EMERGENCY KILL SWITCH TRIGGERED")
        self.is_active = True
        asyncio.create_task(send_alert(
            "Emergency Kill Switch Triggered",
            f"Halting trading, canceling open orders, and flattening positions for: {symbols}",
        ))

        for sym in symbols:
            try:
                await self.client.cancel_all_orders(sym)
                logger.info(f"Successfully canceled all open orders for {sym}")
            except Exception as e:
                logger.error(f"Failed to cancel open orders for {sym}: {e}")

        if self._order_manager is None:
            logger.warning(
                "No OrderManager attached to the kill switch — open positions "
                "were NOT flattened. Call attach_order_manager() during startup."
            )
            return

        try:
            await self._order_manager.flatten_all_positions(reason=ExitReason.KILL_SWITCH)
        except Exception as e:
            logger.error(f"Failed to flatten positions during emergency stop: {e}")

    def reset(self):
        """Deactivates the kill switch, allowing normal trading to resume."""
        logger.warning("Emergency Kill Switch has been RESET. Trading allowed.")
        self.is_active = False
