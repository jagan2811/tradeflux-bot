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
        """Activates the kill switch, cancels every open order (regular AND algo/conditional book), and flattens open positions."""
        logger.critical("EMERGENCY KILL SWITCH TRIGGERED")
        self.is_active = True
        asyncio.create_task(send_alert(
            "Emergency Kill Switch Triggered",
            f"Halting trading, canceling open orders, and flattening positions for: {symbols}",
        ))

        for sym in symbols:
            await self._cancel_every_open_order(sym)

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

    async def _cancel_every_open_order(self, symbol: str) -> None:
        """
        Cancels EVERY currently open order for `symbol`, regular AND
        algo/conditional (STOP_MARKET/TAKE_PROFIT_MARKET) alike.

        Previously this only called cancel_all_orders(), which on Binance
        Futures is DELETE /fapi/v1/allOpenOrders -- the REGULAR book's
        bulk-cancel endpoint only. Every SL/TP bracket this app places
        lives on the separate algo order book (see
        BinanceRestClient.get_open_orders), which has no equivalent
        bulk-cancel call, so an "emergency stop" never actually touched a
        single resting bracket order: they -- and any already-orphaned
        conditional order with no DB row at all, see RC-1 in
        ORDER_LIFECYCLE_AUDIT.md -- stayed live on the exchange, able to
        fill, even after the kill switch believed it had stopped
        everything.

        Fixed by going straight to the broker's own open-order list
        (which already merges both books) and cancelling each order
        individually via cancel_order (which itself tries the regular
        book, then falls back to the algo book). This also incidentally
        cancels any untracked/orphaned order for this symbol, not just
        ones OrderManager/the DB already knows about, since it never
        consults the DB at all -- exactly the class of order an emergency
        stop most needs to reach.
        """
        try:
            open_orders = await self.client.get_open_orders(symbol=symbol)
        except Exception as e:
            logger.error(
                f"Failed to list open orders for {symbol} during emergency stop -- "
                f"falling back to the regular-book bulk cancel only (algo/conditional "
                f"orders will NOT be cancelled by this fallback): {e}"
            )
            try:
                await self.client.cancel_all_orders(symbol)
            except Exception as e2:
                logger.error(f"Regular-book bulk cancel also failed for {symbol}: {e2}")
            return

        if not open_orders:
            logger.info(f"No open orders (regular or algo) found for {symbol}.")
            return

        failures = 0
        for o in open_orders:
            client_order_id = o.get("clientOrderId")
            if not client_order_id:
                continue
            try:
                await self.client.cancel_order(symbol, client_order_id)
            except Exception as e:
                failures += 1
                logger.error(f"Failed to cancel order {client_order_id} ({symbol}) during emergency stop: {e}")

        logger.info(
            f"Emergency stop: cancelled {len(open_orders) - failures}/{len(open_orders)} "
            f"open order(s) (regular + algo) for {symbol}."
        )
        if failures:
            await send_alert(
                "Emergency Stop: Some Orders Not Cancelled",
                f"{failures} of {len(open_orders)} open order(s) for {symbol} could not be "
                f"cancelled during the emergency stop -- check manually.",
            )

    def reset(self):
        """Deactivates the kill switch, allowing normal trading to resume."""
        logger.warning("Emergency Kill Switch has been RESET. Trading allowed.")
        self.is_active = False
