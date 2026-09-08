import asyncio
import uuid
import time
from typing import Dict, Any
from core.models.enums import OrderStatus, OrderSide, OrderType
from core.logging import setup_logger

logger = setup_logger("PaperBroker")

class PaperBrokerClient:
    """
    Simulates a broker for local backtesting or paper trading without network calls.
    Fills market orders instantly based on the last known mocked price.
    """
    def __init__(self):
        self.open_orders: Dict[str, Dict[str, Any]] = {}
        self.mock_prices: Dict[str, float] = {"BTCUSDT": 65000.0, "ETHUSDT": 3500.0, "SOLUSDT": 140.0}
        logger.info("Paper Broker initialized. No real funds will be used.")

    def update_mock_price(self, symbol: str, price: float):
        """Feeds simulated prices to the paper broker."""
        self.mock_prices[symbol] = price

    async def place_order(self, symbol: str, side: str, order_type: str, quantity: float, client_order_id: str) -> dict:
        """Simulates placing an order and returns a mocked exchange response."""
        await asyncio.sleep(0.05)  # Simulate network latency
        
        exchange_order_id = str(uuid.uuid4())
        price = self.mock_prices.get(symbol, 100.0)
        
        # Simulate instant fill for Market orders
        status = OrderStatus.FILLED.value if order_type.upper() == OrderType.MARKET.value else OrderStatus.NEW.value
        
        order_res = {
            "orderId": exchange_order_id,
            "clientOrderId": client_order_id,
            "symbol": symbol,
            "side": side,
            "type": order_type,
            "origQty": str(quantity),
            "executedQty": str(quantity) if status == OrderStatus.FILLED.value else "0",
            "avgPrice": str(price) if status == OrderStatus.FILLED.value else "0",
            "status": status,
            "updateTime": int(time.time() * 1000)
        }
        
        if status == OrderStatus.NEW.value:
            self.open_orders[exchange_order_id] = order_res
            
        logger.debug(f"Paper Order Placed: {symbol} {side} {quantity} @ {price} | Status: {status}")
        return order_res

    async def cancel_all_orders(self, symbol: str) -> list:
        """Simulates mass cancellation."""
        await asyncio.sleep(0.05)
        canceled = []
        keys_to_delete = []
        
        for oid, order in self.open_orders.items():
            if order["symbol"] == symbol:
                order["status"] = OrderStatus.CANCELED.value
                canceled.append(order)
                keys_to_delete.append(oid)
                
        for k in keys_to_delete:
            del self.open_orders[k]
            
        logger.info(f"Paper Broker canceled {len(canceled)} orders for {symbol}")
        return canceled