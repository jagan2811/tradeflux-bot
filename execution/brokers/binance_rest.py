import asyncio
import hmac
import hashlib
import math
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

# Effective 2025-12-09, Binance migrated conditional order types off the
# regular order endpoint entirely — /fapi/v1/order now rejects them with
# error -4120 ("Order type not supported for this endpoint. Please use
# the Algo Order API endpoints instead."). Confirmed live: every bracket
# order this bot placed after that date silently failed at exactly this
# point. STOP_MARKET/TAKE_PROFIT_MARKET must go through /fapi/v1/algoOrder
# instead — see place_order/cancel_order/get_order below.
_ALGO_ORDER_TYPES = {"STOP_MARKET", "TAKE_PROFIT_MARKET"}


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
        # symbol -> (tick_size, step_size), lazily fetched from
        # /fapi/v1/exchangeInfo and cached for the process lifetime (this
        # almost never changes). Confirmed live: our own computed prices
        # (entry * (1 ± pct)) essentially never land on a valid tick —
        # e.g. 79314.191 for BTCUSDT, which only allows multiples of 0.10
        # — and Binance rejects the whole order (-1111) rather than
        # rounding for you.
        self._symbol_filters: Dict[str, tuple] = {}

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
        quiet: bool = False,
    ) -> Any:
        """
        Centralized request handler.

        `retryable` should only be True for idempotent reads (get_order,
        get_open_orders, get_positions, get_account_balance) — never for
        place_order/cancel_order, where a silent retry could duplicate or
        mask a real outcome. See module docstring.

        `quiet` logs a failure at DEBUG instead of ERROR — for the one
        known, 100%-expected-to-sometimes-fail case: get_order()/
        cancel_order()'s own first attempt against the regular order book
        for what's actually an algo-type (STOP_MARKET/TAKE_PROFIT_MARKET)
        order, always answered "Order does not exist" before the algo-book
        fallback finds it. That's not a signal of anything wrong, just
        this account's OMS not tracking which book a given order lives in
        — but at ERROR it was indistinguishable from a real failure and,
        with several bracket orders reconciling in the same cycle, drowned
        out logs that do matter. The algo-book attempt itself (and every
        other caller) is unaffected and still logs at ERROR.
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
                log = logger.debug if quiet else logger.error
                log(f"Binance API Error [{e.response.status_code}]: {e.response.text}")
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

    async def _get_symbol_filters(self, symbol: str) -> tuple:
        """
        Returns (tick_size, step_size, min_notional) for a symbol,
        fetching+caching exchangeInfo on first use. MIN_NOTIONAL varies
        per symbol -- confirmed live: BTCUSDT's is $50, but SOLUSDT and
        ADAUSDC are both $5, a 10x difference the rest of this codebase
        previously assumed away with one hardcoded universal $50.
        """
        symbol = symbol.upper()
        if symbol in self._symbol_filters:
            return self._symbol_filters[symbol]

        info = await self._request("GET", "/fapi/v1/exchangeInfo", {}, signed=False, retryable=True)
        for s in info.get("symbols", []):
            tick_size = step_size = min_notional = None
            for f in s.get("filters", []):
                if f.get("filterType") == "PRICE_FILTER":
                    tick_size = float(f["tickSize"])
                elif f.get("filterType") == "LOT_SIZE":
                    step_size = float(f["stepSize"])
                elif f.get("filterType") == "MIN_NOTIONAL":
                    min_notional = float(f["notional"])
            self._symbol_filters[s["symbol"]] = (tick_size, step_size, min_notional)

        return self._symbol_filters.get(symbol, (None, None, None))

    async def get_min_notional(self, symbol: str, default: float = 5.0) -> float:
        """The real minimum order notional Binance enforces for this specific
        symbol -- falls back to `default` only if exchangeInfo has no
        MIN_NOTIONAL filter for it (shouldn't normally happen)."""
        _, _, min_notional = await self._get_symbol_filters(symbol)
        return min_notional if min_notional is not None else default

    @staticmethod
    def _round_to_step(value: float, step: Optional[float]) -> float:
        if not step or step <= 0:
            return value
        # Round-half-away-from-zero to the nearest step, avoiding float
        # noise (e.g. 79314.191 -> 79314.2, not 79314.19099999999).
        precision = max(0, -int(round(math.log10(step))))
        return round(round(value / step) * step, precision)

    async def _round_price(self, symbol: str, price: float) -> float:
        tick_size, _, _ = await self._get_symbol_filters(symbol)
        return self._round_to_step(price, tick_size)

    async def _round_quantity(self, symbol: str, quantity: float) -> float:
        _, step_size, _ = await self._get_symbol_filters(symbol)
        return self._round_to_step(quantity, step_size)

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
        """
        Routes a new order to Binance Futures. STOP_MARKET/TAKE_PROFIT_MARKET
        go through the Algo Order endpoint (see _ALGO_ORDER_TYPES); every
        other type uses the regular order endpoint.
        """
        order_type = order_type.upper()
        quantity = await self._round_quantity(symbol, quantity)

        if order_type in _ALGO_ORDER_TYPES:
            if not stop_price:
                raise ExecutionError(f"{order_type} orders require a stop_price.")
            stop_price = await self._round_price(symbol, stop_price)
            algo_params = {
                "algoType": "CONDITIONAL",
                "symbol": symbol.upper(),
                "side": side.upper(),
                "type": order_type,
                "clientAlgoId": client_order_id,
                "triggerPrice": stop_price,
                "quantity": quantity,
                "reduceOnly": "true" if reduce_only else "false",
            }
            logger.info(f"Routing algo order to Binance: {symbol} {side} {quantity} ({order_type} @ {stop_price})")
            ack = await self._request("POST", "/fapi/v1/algoOrder", algo_params)
            # Normalized to the same shape a regular order ack has, so
            # OrderManager._place_and_track never needs to know the
            # difference. There is no real orderId yet at placement time
            # (the underlying order only exists once triggered) — algoId
            # stands in for it until the eventual ORDER_TRADE_UPDATE fill
            # event (which reuses this same clientOrderId, confirmed live)
            # overwrites it with the real one.
            return {
                "orderId": ack.get("algoId"),
                "clientOrderId": ack.get("clientAlgoId"),
                "status": ack.get("algoStatus"),
                "executedQty": "0",
                "avgPrice": "0",
            }

        params = {
            "symbol": symbol.upper(),
            "side": side.upper(),
            "type": order_type,
            "quantity": quantity,
            "newClientOrderId": client_order_id,
            "reduceOnly": "true" if reduce_only else None,
        }

        if order_type == "LIMIT":
            if not price:
                raise ExecutionError("LIMIT orders require a price.")
            params["price"] = await self._round_price(symbol, price)
            params["timeInForce"] = "GTC"

        logger.info(f"Routing order to Binance: {symbol} {side} {quantity} ({order_type})")
        return await self._request("POST", "/fapi/v1/order", params)

    async def cancel_order(self, symbol: str, client_order_id: str) -> dict:
        """
        Cancels an order, trying the regular order book first and falling
        back to the algo (conditional) order book on failure — mirrors
        get_order()'s identical fallback, since callers (OrderManager's
        bracket/flatten cancellation) don't track which book a given
        client_order_id lives in.

        This previously defaulted straight to the algo endpoint
        unconditionally, on the assumption every cancel_order call targets
        a STOP_MARKET/TAKE_PROFIT_MARKET bracket leg. That's wrong for a
        regular LIMIT/MARKET reduce-only order (e.g. a dashboard "Limit
        Close Position" request) — confirmed live: cancelling a genuinely
        resting LIMIT close order failed with -2011 "Unknown order sent"
        on every attempt, since /fapi/v1/algoOrder has never heard of a
        non-algo order, while /fapi/v1/order (never tried) would have
        found and cancelled it.
        """
        params = {"symbol": symbol.upper(), "origClientOrderId": client_order_id}
        try:
            return await self._request("DELETE", "/fapi/v1/order", params, quiet=True)
        except ExecutionError:
            pass

        algo_params = {"symbol": symbol.upper(), "clientAlgoId": client_order_id}
        return await self._request("DELETE", "/fapi/v1/algoOrder", algo_params)

    async def cancel_all_orders(self, symbol: str) -> dict:
        params = {"symbol": symbol.upper()}
        return await self._request("DELETE", "/fapi/v1/allOpenOrders", params)

    # ------------------------------------------------------------------
    # Reads — safe to retry on transient failure
    # ------------------------------------------------------------------
    async def get_order(self, symbol: str, client_order_id: str) -> Optional[dict]:
        """
        Queries an order's status, checking both the regular and algo
        (conditional) order books — the caller (OrderManager.resolve_stale_orders)
        doesn't track which kind a given client_order_id is, and both id
        spaces are queried the same way (by clientOrderId), so trying
        both here is simpler and safer than requiring every caller to
        know in advance.
        """
        params = {"symbol": symbol.upper(), "origClientOrderId": client_order_id}
        try:
            return await self._request("GET", "/fapi/v1/order", params, retryable=True, quiet=True)
        except ExecutionError:
            pass

        algo_params = {"symbol": symbol.upper(), "clientAlgoId": client_order_id}
        try:
            algo = await self._request("GET", "/fapi/v1/algoOrder", algo_params, retryable=True)
        except ExecutionError:
            return None

        # Normalize to the same shape a regular order query returns.
        status_map = {"NEW": "NEW", "TRIGGERING": "NEW", "TRIGGERED": "FILLED",
                      "FINISHED": "FILLED", "CANCELED": "CANCELED", "REJECTED": "REJECTED"}
        return {
            "orderId": algo.get("actualOrderId") or algo.get("algoId"),
            "clientOrderId": algo.get("clientAlgoId"),
            "status": status_map.get(algo.get("algoStatus"), algo.get("algoStatus")),
            "executedQty": algo.get("actualQty") or "0",
            "avgPrice": algo.get("actualPrice") or "0",
        }

    async def get_open_orders(self, symbol: Optional[str] = None) -> List[dict]:
        params = {"symbol": symbol.upper()} if symbol else {}
        return await self._request("GET", "/fapi/v1/openOrders", params, retryable=True)

    async def get_positions(self) -> List[dict]:
        return await self._request("GET", "/fapi/v2/positionRisk", {}, retryable=True)

    async def get_account_balance(self) -> list:
        return await self._request("GET", "/fapi/v2/balance", {}, retryable=True)

    async def set_leverage(self, symbol: str, leverage: int) -> dict:
        """
        Actually sets this symbol's leverage on Binance -- retryable
        because it's idempotent (setting the same value twice is a no-op
        on Binance's side, unlike place_order/cancel_order where a
        retried call could double-submit or double-cancel).

        Confirmed live: nothing in this codebase called this before --
        the dashboard's per-bot "leverage" setting (bot_configs.leverage)
        was purely local, never pushed to the exchange. The leverage
        actually governing margin/liquidation on Binance was whatever was
        already configured there (or Binance's own default), completely
        disconnected from what the dashboard showed or let you set.
        """
        params = {"symbol": symbol.upper(), "leverage": int(leverage)}
        return await self._request("POST", "/fapi/v1/leverage", params, retryable=True)

    # Stablecoins Binance Futures accepts as margin, valued 1:1 with USD —
    # no ticker lookup needed for these.
    _USD_STABLES = {"USDT", "USDC", "BUSD", "FDUSD", "DAI"}

    async def get_total_margin_balance_usd(self) -> float:
        """
        The account's real cross-asset equity in USD, matching what
        Binance's own UI shows as "Margin Balance" — sum of every margin
        asset's (crossWalletBalance + crossUnPnl), converted to USD.

        NOT the same as /fapi/v2/account's totalMarginBalance: that field
        is scoped to the USDT-margined book alone. Confirmed live: on an
        account holding USDT, USDC, and BTC as margin (Multi-Assets Mode
        off), totalMarginBalance reported only the USDT portion (~$5,037)
        while the account's real combined balance was ~$10,797. This sums
        every asset explicitly instead, pricing non-stable assets off
        their own <ASSET>USDT ticker.
        """
        balances = await self._request("GET", "/fapi/v2/balance", {}, retryable=True)
        prices = await self._request("GET", "/fapi/v1/ticker/price", {}, signed=False, retryable=True)
        price_by_symbol = {p["symbol"]: float(p["price"]) for p in prices}

        total_usd = 0.0
        for b in balances:
            value = float(b["crossWalletBalance"]) + float(b["crossUnPnl"])
            if value == 0:
                continue
            asset = b["asset"]
            if asset in self._USD_STABLES:
                total_usd += value
                continue
            price = price_by_symbol.get(f"{asset}USDT")
            if price is None:
                logger.warning(f"No USDT ticker for margin asset {asset}; excluding ${value:.4f} from total equity")
                continue
            total_usd += value * price
        return total_usd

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
