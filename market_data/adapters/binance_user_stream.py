import asyncio
import json
import time
from typing import Optional

import websockets

from core.logging import setup_logger
from core.config.settings import settings
from core.models.enums import OrderSide, OrderStatus
from core.models.events import ExecutionReportEvent
from execution.brokers.base import ExecutionReportHandler
from execution.brokers.binance_rest import BinanceRestClient

logger = setup_logger("BinanceUserStream")

# Binance requires a listenKey keepalive within 60 minutes; we ping well
# before that to tolerate a slow/late tick in the keepalive loop.
_LISTEN_KEY_KEEPALIVE_INTERVAL_SECONDS = 30 * 60

# Binance order-status strings map 1:1 onto our OrderStatus enum values
# except NEW's synonyms used for partial-fill continuations.
_STATUS_MAP = {
    "NEW": OrderStatus.NEW,
    "PARTIALLY_FILLED": OrderStatus.PARTIALLY_FILLED,
    "FILLED": OrderStatus.FILLED,
    "CANCELED": OrderStatus.CANCELED,
    "EXPIRED": OrderStatus.EXPIRED,
    "REJECTED": OrderStatus.REJECTED,
}


class BinanceUserStreamClient:
    """
    LIVE-ONLY. Listens to Binance Futures' user-data-stream
    (ORDER_TRADE_UPDATE events) and turns each one into the same
    ExecutionReportEvent shape PaperBrokerClient emits, so
    execution/oms/order_manager.py never needs to know which broker mode
    is active. Composed with BinanceRestClient inside
    execution/brokers/live_broker.py.

    Not instantiated anywhere unless settings.TRADING_MODE == "live".
    """

    def __init__(self, rest_client: BinanceRestClient):
        self.rest_client = rest_client
        self.listen_key: Optional[str] = None
        self.is_running = False
        self._handler: Optional[ExecutionReportHandler] = None
        self._ws_task: Optional[asyncio.Task] = None
        self._keepalive_task: Optional[asyncio.Task] = None

    def set_execution_report_handler(self, handler: ExecutionReportHandler) -> None:
        self._handler = handler

    async def start(self) -> None:
        self.listen_key = await self.rest_client.create_listen_key()
        self.is_running = True
        self._ws_task = asyncio.create_task(self._run())
        self._keepalive_task = asyncio.create_task(self._keepalive_loop())
        logger.info("Binance user-data-stream started.")

    async def stop(self) -> None:
        self.is_running = False
        for task in (self._ws_task, self._keepalive_task):
            if task is not None:
                task.cancel()
        if self.listen_key:
            try:
                await self.rest_client.close_listen_key()
            except Exception as e:
                logger.warning(f"Failed to close listenKey cleanly: {e}")
        logger.info("Binance user-data-stream stopped.")

    async def _keepalive_loop(self) -> None:
        while self.is_running:
            await asyncio.sleep(_LISTEN_KEY_KEEPALIVE_INTERVAL_SECONDS)
            try:
                await self.rest_client.keepalive_listen_key()
                logger.debug("listenKey keepalive ping sent.")
            except Exception as e:
                logger.error(f"listenKey keepalive failed: {e}")

    async def _run(self) -> None:
        while self.is_running:
            try:
                # A fresh listenKey every attempt, not just at start() -- if a
                # disconnect coincides with (or is caused by) a network blip
                # that also breaks the keepalive loop, the old listenKey can
                # go stale while we're down. Reconnecting with a stale key
                # still completes the WS handshake but then never receives
                # another event again, silently, with no further errors --
                # exactly what happened live: an 18-minute network outage
                # left every fill after it unconfirmed, which let strategies
                # keep re-entering (is_flat() never learned a fill happened),
                # repeatedly flipping a real position on the exchange.
                self.listen_key = await self.rest_client.create_listen_key()
                url = f"{settings.binance_ws_base}/{self.listen_key}"
                async with websockets.connect(url, ping_interval=None) as ws:
                    logger.info("Connected to Binance user-data-stream.")
                    while self.is_running:
                        msg = await ws.recv()
                        await self._handle_message(json.loads(msg))
            except websockets.exceptions.ConnectionClosed as e:
                logger.warning(f"User-data-stream closed: {e}. Reconnecting in 5s...")
                await asyncio.sleep(5)
            except Exception as e:
                logger.error(f"Unexpected user-data-stream error: {e}. Reconnecting in 5s...")
                await asyncio.sleep(5)

    async def _handle_message(self, data: dict) -> None:
        if data.get("e") != "ORDER_TRADE_UPDATE" or self._handler is None:
            return

        order = data.get("o", {})
        status = _STATUS_MAP.get(order.get("X"))
        if status is None:
            logger.warning(f"Unhandled order status from user stream: {order.get('X')}")
            return

        try:
            event = ExecutionReportEvent(
                order_id=str(order.get("i")),
                client_order_id=order.get("c"),
                symbol=order.get("s"),
                side=OrderSide(order.get("S")),
                status=status,
                filled_quantity=float(order.get("z", 0)),
                average_price=float(order.get("ap", 0)),
                commission_paid=float(order.get("n", 0) or 0),
                commission_asset=order.get("N"),
            )
        except Exception as e:
            logger.error(f"Failed to parse ORDER_TRADE_UPDATE payload: {e} | raw={order}")
            return

        await self._handler(event)
