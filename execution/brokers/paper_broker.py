import asyncio
import time
import uuid
from typing import Any, Dict, List, Optional

from core.config.settings import TAKER_FEE_PCT
from core.models.enums import OrderStatus, OrderSide, OrderType
from core.models.events import ExecutionReportEvent
from core.logging import setup_logger
from execution.brokers.base import BrokerClient
from execution.position_tracker import PositionTracker

logger = setup_logger("PaperBroker")

# Typical Binance Futures taker fee. Applied to every simulated fill so
# realized PnL and account equity are not fee-blind. Sourced from
# core.config.settings so strategies computing an advertised net target
# return (e.g. GoalHunterStrategy) net out the exact same fee this
# simulates, rather than two independently-hardcoded numbers drifting
# apart.
TAKER_FEE_RATE = TAKER_FEE_PCT / 100.0


class PaperBrokerClient(BrokerClient):
    """
    Simulates a broker for local paper trading without network calls.

    MARKET orders fill instantly against the last known mock price.
    STOP_MARKET / TAKE_PROFIT_MARKET orders rest until update_mock_price()
    observes the trigger being crossed, then fill at that price — this is
    what lets the exit-management logic in execution/oms/order_manager.py
    place real bracket orders and have them actually close positions
    during paper trading, exactly as they would against the live broker.

    Every fill (instant or triggered) is delivered through the same
    `_emit_execution_report` callback a live user-data-stream would use,
    scheduled via asyncio.create_task so it arrives *after* place_order's
    synchronous ack returns — mirroring how a real fill notification
    always arrives asynchronously, later, over the user-data-stream.
    """

    def __init__(self, starting_balance: float = 10000.0):
        self.mock_prices: Dict[str, float] = {"BTCUSDT": 65000.0, "ETHUSDT": 3500.0, "SOLUSDT": 140.0}

        # client_order_id -> resting order dict, for STOP_MARKET/TAKE_PROFIT_MARKET/LIMIT
        self.resting_orders: Dict[str, Dict[str, Any]] = {}
        # client_order_id -> last known terminal order dict, for get_order() after fill/cancel
        self.order_history: Dict[str, Dict[str, Any]] = {}

        # Simulation-only position/equity bookkeeping (NOT the DB ledger —
        # that lives in the `positions` table, updated by OrderManager from
        # the execution reports this class emits). Reusing PositionTracker
        # here is exactly the "don't leave working code as dead code" fix
        # from the audit: this class previously existed but was never
        # instantiated by anything.
        self.position_tracker = PositionTracker()
        self.starting_balance = starting_balance
        self.total_commission_paid = 0.0
        self.total_realized_pnl = 0.0

        self._background_tasks: set = set()

        logger.info(f"Paper Broker initialized with ${starting_balance:,.2f} simulated equity. No real funds will be used.")

    def update_mock_price(self, symbol: str, price: float) -> None:
        """Feeds simulated prices to the paper broker and checks resting-order triggers."""
        self.mock_prices[symbol] = price
        self.position_tracker.update_mark_price(symbol, price)

        triggered = [
            o for o in self.resting_orders.values()
            if o["symbol"] == symbol and self._is_triggered(o, price)
        ]
        for order in triggered:
            task = asyncio.create_task(self._fill_resting_order(order, price))
            self._background_tasks.add(task)
            task.add_done_callback(self._background_tasks.discard)

    @staticmethod
    def _is_triggered(order: Dict[str, Any], price: float) -> bool:
        order_type = order["order_type"]
        stop_price = order["stop_price"]
        if order_type == OrderType.STOP_MARKET.value:
            # BUY-side stop triggers on price rising through it (stop-buy to
            # close a short); SELL-side stop triggers on price falling
            # through it (stop-loss on a long).
            if order["side"] == OrderSide.BUY.value:
                return price >= stop_price
            return price <= stop_price
        if order_type == OrderType.TAKE_PROFIT_MARKET.value:
            if order["side"] == OrderSide.BUY.value:
                return price <= stop_price
            return price >= stop_price
        if order_type == OrderType.LIMIT.value:
            # Previously missing entirely -- a LIMIT order rested forever
            # and never filled in paper mode (only STOP_MARKET/
            # TAKE_PROFIT_MARKET were handled). BUY fills at-or-below the
            # limit; SELL fills at-or-above it -- standard limit semantics.
            limit_price = order.get("price")
            if limit_price is None:
                return False
            if order["side"] == OrderSide.BUY.value:
                return price <= limit_price
            return price >= limit_price
        return False

    async def _fill_resting_order(self, order: Dict[str, Any], fill_price: float) -> None:
        client_order_id = order["client_order_id"]
        # Another trigger (e.g. the OCO sibling) may have already removed it.
        if client_order_id not in self.resting_orders:
            return
        del self.resting_orders[client_order_id]

        await self._settle_fill(order, fill_price)

        # OCO behavior: cancel the sibling bracket order once one leg fills.
        oco_group = order.get("oco_group")
        if oco_group:
            siblings = [o for o in self.resting_orders.values() if o.get("oco_group") == oco_group]
            for sibling in siblings:
                await self.cancel_order(sibling["symbol"], sibling["client_order_id"])

    async def _settle_fill(self, order: Dict[str, Any], fill_price: float) -> None:
        symbol = order["symbol"]
        side = OrderSide(order["side"])
        quantity = order["quantity"]

        commission = fill_price * quantity * TAKER_FEE_RATE
        self.total_commission_paid += commission

        realized_before = self.position_tracker.get_position(symbol).realized_pnl
        self.position_tracker.update_on_fill(symbol, side, quantity, fill_price)
        realized_after = self.position_tracker.get_position(symbol).realized_pnl
        self.total_realized_pnl += (realized_after - realized_before)

        # update_on_fill() changes position size/avg_entry_price but does
        # not touch unrealized_pnl — only update_mark_price() does. Without
        # this call, a just-closed position keeps its stale pre-close
        # unrealized_pnl (e.g. from the last tick before this fill), which
        # would then be double-counted on top of the realized_pnl this fill
        # just booked. Re-marking at the fill price makes unrealized_pnl
        # correct immediately (0 if fully closed) rather than waiting for
        # the next incoming tick.
        self.position_tracker.update_mark_price(symbol, fill_price)

        filled = {
            **order,
            "status": OrderStatus.FILLED.value,
            "executedQty": str(quantity),
            "avgPrice": str(fill_price),
            "updateTime": int(time.time() * 1000),
        }
        self.order_history[order["client_order_id"]] = filled

        logger.info(
            f"Paper Order Filled: {symbol} {side.value} {quantity} @ {fill_price} "
            f"(commission: {commission:.4f})"
        )

        event = ExecutionReportEvent(
            order_id=order["exchange_order_id"],
            client_order_id=order["client_order_id"],
            symbol=symbol,
            side=side,
            status=OrderStatus.FILLED,
            filled_quantity=quantity,
            average_price=fill_price,
            commission_paid=commission,
            commission_asset="USDT",
        )
        await self._emit_execution_report(event)

    async def place_order(
        self,
        symbol: str,
        side: str,
        order_type: str,
        quantity: float,
        client_order_id: str,
        price: Optional[float] = None,
        stop_price: Optional[float] = None,
        reduce_only: bool = False,
        oco_group: Optional[str] = None,
    ) -> Dict[str, Any]:
        await asyncio.sleep(0.05)  # Simulate network latency

        exchange_order_id = str(uuid.uuid4())
        mock_price = self.mock_prices.get(symbol, 100.0)

        order = {
            "orderId": exchange_order_id,
            "exchange_order_id": exchange_order_id,
            "clientOrderId": client_order_id,
            "client_order_id": client_order_id,
            "symbol": symbol,
            "side": side,
            "order_type": order_type,
            "type": order_type,
            "origQty": str(quantity),
            "quantity": quantity,
            "reduce_only": reduce_only,
            "oco_group": oco_group,
            "stop_price": stop_price,
            "price": price,
        }

        if order_type.upper() == OrderType.MARKET.value:
            order["status"] = OrderStatus.NEW.value
            ack = {**order, "executedQty": "0", "avgPrice": "0", "updateTime": int(time.time() * 1000)}
            # Fill arrives asynchronously, after this ack returns to the
            # caller — mirroring a real exchange's separate fill event.
            task = asyncio.create_task(self._settle_fill(order, mock_price))
            self._background_tasks.add(task)
            task.add_done_callback(self._background_tasks.discard)
            logger.debug(f"Paper Order Accepted: {symbol} {side} {quantity} (MARKET, filling async)")
            return ack

        # STOP_MARKET / TAKE_PROFIT_MARKET / LIMIT: rest until triggered.
        if stop_price is None and order_type.upper() != OrderType.LIMIT.value:
            raise ValueError(f"{order_type} orders require a stop_price.")

        order["status"] = OrderStatus.NEW.value
        self.resting_orders[client_order_id] = order
        if order_type.upper() == OrderType.LIMIT.value and self._is_triggered(order, mock_price):
            # A marketable limit fills at once at the market price (no worse
            # than its limit), as on the exchange.
            task = asyncio.create_task(self._fill_resting_order(order, mock_price))
            self._background_tasks.add(task)
            task.add_done_callback(self._background_tasks.discard)
        logger.info(f"Paper Order Resting: {symbol} {side} {quantity} {order_type} @ trigger {stop_price}")
        return {**order, "executedQty": "0", "avgPrice": "0", "updateTime": int(time.time() * 1000)}

    async def cancel_order(self, symbol: str, client_order_id: str) -> Dict[str, Any]:
        await asyncio.sleep(0.02)
        order = self.resting_orders.pop(client_order_id, None)
        if order is None:
            return {"symbol": symbol, "clientOrderId": client_order_id, "status": "NOT_FOUND"}

        canceled = {**order, "status": OrderStatus.CANCELED.value, "updateTime": int(time.time() * 1000)}
        self.order_history[client_order_id] = canceled

        event = ExecutionReportEvent(
            order_id=order["exchange_order_id"],
            client_order_id=client_order_id,
            symbol=symbol,
            side=OrderSide(order["side"]),
            status=OrderStatus.CANCELED,
            filled_quantity=0.0,
            average_price=0.0,
        )
        # Scheduled via asyncio.create_task rather than awaited inline --
        # two reasons: (1) it mirrors how a real cancel confirmation always
        # arrives later over a separate channel (the live user-data-stream),
        # never synchronously within the REST cancel call itself, same
        # principle _settle_fill already follows for fills; (2) critically,
        # every OrderManager call site that cancels an order
        # (_cancel_and_mark) is itself always invoked while already holding
        # that order's (bot_id, symbol) lock (see
        # execution/oms/order_manager.py's class docstring on concurrency).
        # Awaiting the execution-report handler inline here would call back
        # into OrderManager.on_execution_report, which tries to acquire
        # that same non-reentrant lock -- deadlocking the paper broker (and
        # every test that exercises a cancel path) instantly.
        task = asyncio.create_task(self._emit_execution_report(event))
        self._background_tasks.add(task)
        task.add_done_callback(self._background_tasks.discard)
        return canceled

    async def cancel_all_orders(self, symbol: str) -> List[Dict[str, Any]]:
        await asyncio.sleep(0.05)
        ids = [oid for oid, o in self.resting_orders.items() if o["symbol"] == symbol]
        canceled = []
        for client_order_id in ids:
            canceled.append(await self.cancel_order(symbol, client_order_id))
        logger.info(f"Paper Broker canceled {len(canceled)} resting orders for {symbol}")
        return canceled

    async def get_order(self, symbol: str, client_order_id: str) -> Optional[Dict[str, Any]]:
        if client_order_id in self.resting_orders:
            return self.resting_orders[client_order_id]
        return self.order_history.get(client_order_id)

    async def get_open_orders(self, symbol: Optional[str] = None) -> List[Dict[str, Any]]:
        orders = list(self.resting_orders.values())
        if symbol:
            orders = [o for o in orders if o["symbol"] == symbol]
        return orders

    async def get_positions(self) -> List[Dict[str, Any]]:
        return [
            {
                "symbol": symbol,
                "size": pos.size,
                "avg_entry_price": pos.average_entry_price,
                "unrealized_pnl": pos.unrealized_pnl,
                "realized_pnl": pos.realized_pnl,
            }
            for symbol, pos in self.position_tracker.positions.items()
            if pos.size != 0
        ]

    async def get_account_balance(self) -> Dict[str, Any]:
        unrealized = sum(p.unrealized_pnl for p in self.position_tracker.positions.values())
        equity = self.starting_balance + self.total_realized_pnl - self.total_commission_paid + unrealized
        return {
            "equity": equity,
            "available": equity,
            "realized_pnl": self.total_realized_pnl,
            "unrealized_pnl": unrealized,
            "commission_paid": self.total_commission_paid,
        }
