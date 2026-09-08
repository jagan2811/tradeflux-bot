import hmac
import hashlib
import time
from urllib.parse import urlencode
from typing import Dict, Any, Optional

import httpx
from core.config.settings import settings
from core.logging import setup_logger
from core.exceptions import ExecutionError, ConfigurationError

logger = setup_logger("BinanceREST")


class BinanceRestClient:
    """
    Live implementation of the Binance Futures/Spot REST API.
    Handles HMAC-SHA256 signature generation and request routing.
    """
    def __init__(self):
        self.base_url = settings.binance_rest_base
        self.api_key = settings.BINANCE_API_KEY
        self.api_secret = settings.BINANCE_API_SECRET
        self.recv_window = 5000

        # Warn immediately at construction time so missing credentials surface
        # in the startup log rather than as a cryptic 401 from Binance later.
        if not self.api_key:
            logger.warning(
                "BINANCE_API_KEY is not set. All signed requests will be rejected "
                "by the exchange with HTTP 401."
            )
        if not self.api_secret:
            logger.warning(
                "BINANCE_API_SECRET is not set. Signature generation will produce "
                "an invalid HMAC and all requests will be rejected."
            )

    def _assert_credentials(self):
        """
        Raises ConfigurationError before making any signed request if
        credentials are missing, giving a clear error instead of a
        confusing 401/403 from the exchange.
        """
        if not self.api_key or not self.api_secret:
            raise ConfigurationError(
                "Binance API credentials are missing. "
                "Set BINANCE_API_KEY and BINANCE_API_SECRET in your .env file."
            )

    def _generate_signature(self, query_string: str) -> str:
        """Generates the HMAC-SHA256 signature required by Binance."""
        return hmac.new(
            self.api_secret.encode("utf-8"),
            query_string.encode("utf-8"),
            hashlib.sha256,
        ).hexdigest()

    def _build_signed_params(self, params: Dict[str, Any]) -> Dict[str, Any]:
        """Injects timestamp and recvWindow, then attaches the cryptographic signature."""
        params["timestamp"] = int(time.time() * 1000)
        params["recvWindow"] = self.recv_window

        # Remove None values before signing so they don't corrupt the signature
        params = {k: v for k, v in params.items() if v is not None}

        query_string = urlencode(params, doseq=True)
        params["signature"] = self._generate_signature(query_string)
        return params

    async def _request(
        self, method: str, endpoint: str, params: Dict[str, Any] = None
    ) -> dict:
        """Centralized request handler with credential check and error wrapping."""
        self._assert_credentials()

        url = f"{self.base_url}{endpoint}"
        headers = {"X-MBX-APIKEY": self.api_key}
        signed_params = self._build_signed_params(params or {})

        async with httpx.AsyncClient() as client:
            try:
                response = await client.request(
                    method, url, params=signed_params, headers=headers
                )
                response.raise_for_status()
                return response.json()
            except httpx.HTTPStatusError as e:
                logger.error(
                    f"Binance API Error [{e.response.status_code}]: {e.response.text}"
                )
                raise ExecutionError(f"API HTTP Error: {e.response.text}")
            except httpx.RequestError as e:
                logger.error(f"Network error calling Binance API: {e}")
                raise ExecutionError(f"Network Request Error: {e}")

    async def place_order(
        self,
        symbol: str,
        side: str,
        order_type: str,
        quantity: float,
        client_order_id: str,
        price: Optional[float] = None,
    ) -> dict:
        """
        Routes a new order to the exchange.
        Endpoint assumes Binance Futures (/fapi/v1/order).
        Adjust to /api/v3/order for Spot.
        """
        params = {
            "symbol": symbol.upper(),
            "side": side.upper(),
            "type": order_type.upper(),
            "quantity": quantity,
            "newClientOrderId": client_order_id,
        }

        if order_type.upper() == "LIMIT":
            if not price:
                raise ExecutionError("LIMIT orders require a price.")
            params["price"] = price
            params["timeInForce"] = "GTC"

        logger.info(f"Routing order to Binance: {symbol} {side} {quantity}")
        return await self._request("POST", "/fapi/v1/order", params)

    async def cancel_all_orders(self, symbol: str) -> dict:
        """Mass cancel endpoint (Futures specific implementation)."""
        params = {"symbol": symbol.upper()}
        return await self._request("DELETE", "/fapi/v1/allOpenOrders", params)

    async def get_account_balance(self) -> list:
        """Retrieves current account balances."""
        return await self._request("GET", "/fapi/v2/balance")