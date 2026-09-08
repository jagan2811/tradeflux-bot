import asyncio
import hmac
import hashlib
import time
from urllib.parse import urlencode
from typing import Dict, Any, List, Optional

import httpx
from core.config.settings import settings
from core.logging import setup_logger
from core.exceptions import ExecutionError, ConfigurationError

logger = setup_logger("BinanceREST")

# Number of retry attempts for *transient* failures (timeouts, connection
# errors, 5xx). Order-mutating calls (place/cancel) deliberately do NOT
# retry here — a retried POST /order could double-submit; the OMS is
# responsible for deciding what to do about an ambiguous outcome via
# get_order(), not this client silently retrying a write.
_READ_RETRY_ATTEMPTS = 3
_READ_RETRY_BACKOFF_SECONDS = 0.5


class BinanceRestClient:
    """
    Live implementation of the Binance Futures REST API.
    Handles HMAC-SHA256 signature generation, request routing, connection
    pooling, and listenKey (user-data-stream) lifecycle management.

    This class is intentionally NOT a BrokerClient itself — it is the pure
    REST transport. execution/brokers/live_broker.py composes this with
    market_data/adapters/binance_user_stream.py to satisfy the BrokerClient
    interface, keeping "send a request" and "listen for fills" as separate
    concerns, the same way the existing market-data WS adapter is separate
    from everything else.
    """
    def __init__(self):
        self.base_url = settings.binance_rest_base
        self.api_key = settings.BINANCE_API_KEY
        self.api_secret = settings.BINANCE_API_SECRET
        self.recv_window = 5000
        self._client: Optional[httpx.AsyncClient] = None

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

    async def start(self) -> None:
        """Opens the pooled HTTP client. Call once before issuing requests."""
        if self._client is None:
            self._client = httpx.AsyncClient(timeout=settings.HTTP_TIMEOUT_SECONDS)

    async def stop(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    def _client_or_raise(self) -> httpx.AsyncClient:
        if self._client is None:
            # Lazily open rather than forcing every caller to remember
            # start() — but start()/stop() should still be called by the
            # owning process for clean pool shutdown.
            self._client = httpx.AsyncClient(timeout=settings.HTTP_TIMEOUT_SECONDS)
        return self._client

    def _assert_credentials(self):
        if not self.api_key or not self.api_secret:
            raise ConfigurationError(
                "Binance API credentials are missing. "
                "Set BINANCE_API_KEY and BINANCE_API_SECRET in your .env file."
            )

    def _generate_signature(self, query_string: str) -> str:
        return hmac.new(
            self.api_secret.encode("utf-8"),
            query_string.encode("utf-8"),
            hashlib.sha256,
        ).hexdigest()

    def _build_signed_params(self, params: Dict[str, Any]) -> Dict[str, Any]:
        params["timestamp"] = int(time.time() * 1000)
        params["recvWindow"] = self.recv_window
        params = {k: v for k, v in params.items() if v is not None}
        query_string = urlencode(params, doseq=True)
        params["signature"] = self._generate_signature(query_string)
        return params

    async def _request(
        self,
        method: str,
        endpoint: str,
        params: Dict[str, Any] = None,
        signed: bool = True,
        retryable: bool = False,
    ) -> Any:
        """
        Centralized request handler.

        `retryable` should only be True for idempotent reads (get_order,
        get_open_orders, get_positions, get_account_balance) — never for
        place_order/cancel_order, where a silent retry could duplicate or
        mask a real outcome. See module docstring.
        """
        if signed:
            self._assert_credentials()

        url = f"{self.base_url}{endpoint}"
        headers = {"X-MBX-APIKEY": self.api_key} if self.api_key else {}
        request_params = self._build_signed_params(params or {}) if signed else (params or {})

        client = self._client_or_raise()
        attempts = _READ_RETRY_ATTEMPTS if retryable else 1

        last_error: Optional[Exception] = None
        for attempt in range(1, attempts + 1):
            try:
                response = await client.request(method, url, params=request_params, headers=headers)
                response.raise_for_status()
                return response.json()
            except httpx.HTTPStatusError as e:
                logger.error(f"Binance API Error [{e.response.status_code}]: {e.response.text}")
                # 4xx are not transient — don't retry regardless of `retryable`.
                if e.response.status_code < 500:
                    raise ExecutionError(f"API HTTP Error: {e.response.text}")
                last_error = e
            except httpx.RequestError as e:
                logger.error(f"Network error calling Binance API ({endpoint}), attempt {attempt}/{attempts}: {e}")
                last_error = e

            if attempt < attempts:
                await asyncio.sleep(_READ_RETRY_BACKOFF_SECONDS * attempt)

        raise ExecutionError(f"Request to {endpoint} failed after {attempts} attempt(s): {last_error}")

    # ------------------------------------------------------------------
    # Order placement / cancellation (NOT retried — see _request docstring)
    # ------------------------------------------------------------------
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
    ) -> dict:
        """Routes a new order to Binance Futures (/fapi/v1/order)."""
        params = {
            "symbol": symbol.upper(),
            "side": side.upper(),
            "type": order_type.upper(),
            "quantity": quantity,
            "newClientOrderId": client_order_id,
            "reduceOnly": "true" if reduce_only else None,
        }

        if order_type.upper() == "LIMIT":
            if not price:
                raise ExecutionError("LIMIT orders require a price.")
            params["price"] = price
            params["timeInForce"] = "GTC"

        if order_type.upper() in ("STOP_MARKET", "TAKE_PROFIT_MARKET"):
            if not stop_price:
                raise ExecutionError(f"{order_type} orders require a stop_price.")
            params["stopPrice"] = stop_price

        logger.info(f"Routing order to Binance: {symbol} {side} {quantity} ({order_type})")
        return await self._request("POST", "/fapi/v1/order", params)

    async def cancel_order(self, symbol: str, client_order_id: str) -> dict:
        params = {"symbol": symbol.upper(), "origClientOrderId": client_order_id}
        return await self._request("DELETE", "/fapi/v1/order", params)

    async def cancel_all_orders(self, symbol: str) -> dict:
        params = {"symbol": symbol.upper()}
        return await self._request("DELETE", "/fapi/v1/allOpenOrders", params)

    # ------------------------------------------------------------------
    # Reads — safe to retry on transient failure
    # ------------------------------------------------------------------
    async def get_order(self, symbol: str, client_order_id: str) -> Optional[dict]:
        params = {"symbol": symbol.upper(), "origClientOrderId": client_order_id}
        try:
            return await self._request("GET", "/fapi/v1/order", params, retryable=True)
        except ExecutionError:
            return None

    async def get_open_orders(self, symbol: Optional[str] = None) -> List[dict]:
        params = {"symbol": symbol.upper()} if symbol else {}
        return await self._request("GET", "/fapi/v1/openOrders", params, retryable=True)

    async def get_positions(self) -> List[dict]:
        return await self._request("GET", "/fapi/v2/positionRisk", {}, retryable=True)

    async def get_account_balance(self) -> list:
        return await self._request("GET", "/fapi/v2/balance", {}, retryable=True)

    # ------------------------------------------------------------------
    # User-data-stream (listenKey) lifecycle — consumed by
    # market_data/adapters/binance_user_stream.py
    # ------------------------------------------------------------------
    async def create_listen_key(self) -> str:
        result = await self._request("POST", "/fapi/v1/listenKey", {}, signed=False)
        return result["listenKey"]

    async def keepalive_listen_key(self) -> None:
        await self._request("PUT", "/fapi/v1/listenKey", {}, signed=False)

    async def close_listen_key(self) -> None:
        await self._request("DELETE", "/fapi/v1/listenKey", {}, signed=False)
