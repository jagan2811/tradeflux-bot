from typing import Any, Dict, List, Optional

from core.logging import setup_logger
from execution.brokers.base import BrokerClient, ExecutionReportHandler
from execution.brokers.binance_rest import BinanceRestClient
from market_data.adapters.binance_user_stream import BinanceUserStreamClient

logger = setup_logger("LiveBroker")


class LiveBrokerClient(BrokerClient):
    """
    LIVE-ONLY. Composes BinanceRestClient (order placement/queries) with
    BinanceUserStreamClient (fill notifications) into a single object that
    satisfies the BrokerClient interface — the same interface
    PaperBrokerClient satisfies. This is the object
    execution/brokers/factory.py hands to the OMS when
    settings.TRADING_MODE == "live"; nothing above this layer needs to
    change to go live.

    Not constructed anywhere unless TRADING_MODE == "live" (see factory.py).
    """

    def __init__(self):
        self.rest = BinanceRestClient()
        self.user_stream = BinanceUserStreamClient(self.rest)

    def set_execution_report_handler(self, handler: ExecutionReportHandler) -> None:
        super().set_execution_report_handler(handler)
        self.user_stream.set_execution_report_handler(handler)

    def set_resync_handler(self, handler) -> None:
        self.user_stream.set_resync_handler(handler)

    async def start(self) -> None:
        await self.rest.start()
        await self.user_stream.start()
        logger.warning(
            "LIVE trading broker started — orders placed from this process "
            "will hit the real exchange (or testnet, per BINANCE_TESTNET)."
        )

    async def stop(self) -> None:
        await self.user_stream.stop()
        await self.rest.stop()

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
        # oco_group is accepted (to match BrokerClient's contract) but not
        # forwarded to Binance -- it has no server-side meaning there. See
        # BrokerClient.place_order's docstring.
        return await self.rest.place_order(
            symbol, side, order_type, quantity, client_order_id,
            price=price, stop_price=stop_price, reduce_only=reduce_only,
        )

    async def cancel_order(self, symbol: str, client_order_id: str) -> Dict[str, Any]:
        return await self.rest.cancel_order(symbol, client_order_id)

    async def cancel_all_orders(self, symbol: str) -> List[Dict[str, Any]]:
        result = await self.rest.cancel_all_orders(symbol)
        return result if isinstance(result, list) else [result]

    async def get_order(self, symbol: str, client_order_id: str) -> Optional[Dict[str, Any]]:
        return await self.rest.get_order(symbol, client_order_id)

    async def get_open_orders(self, symbol: Optional[str] = None) -> List[Dict[str, Any]]:
        return await self.rest.get_open_orders(symbol)

    async def get_positions(self) -> List[Dict[str, Any]]:
        raw = await self.rest.get_positions()
        return [p for p in raw if float(p.get("positionAmt", 0)) != 0]

    async def get_min_notional(self, symbol: str) -> float:
        return await self.rest.get_min_notional(symbol)

    async def get_max_quantity(self, symbol: str, order_type: str = "MARKET") -> Optional[float]:
        return await self.rest.get_max_quantity(symbol, order_type)

    async def set_leverage(self, symbol: str, leverage: int) -> None:
        await self.rest.set_leverage(symbol, leverage)

    async def get_account_balance(self) -> Dict[str, Any]:
        balances = await self.rest.get_account_balance()
        usdt = next((b for b in balances if b.get("asset") == "USDT"), {})
        equity = float(usdt.get("balance", 0))
        return {
            "equity": equity,
            "available": float(usdt.get("availableBalance", equity)),
            "raw": balances,
        }

    async def get_real_equity_usd(self) -> float:
        """See BrokerClient.get_real_equity_usd's docstring for why this
        (not get_account_balance, which is USDT-only) is the number
        risk-critical callers need."""
        return await self.rest.get_total_margin_balance_usd()

    async def get_funding_fee_history(self, start_time_ms: Optional[int] = None) -> List[Dict[str, Any]]:
        return await self.rest.get_income_history(income_type="FUNDING_FEE", start_time_ms=start_time_ms)

    async def get_account_trades(self, symbol: str, start_time_ms: int) -> List[Dict[str, Any]]:
        return await self.rest.get_account_trades(symbol, start_time_ms)

    async def get_order_trades(self, symbol: str, order_id: str) -> List[Dict[str, Any]]:
        return await self.rest.get_order_trades(symbol, order_id)

    async def get_account_modes(self):
        return await self.rest.get_account_modes()
