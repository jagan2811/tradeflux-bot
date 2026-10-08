import asyncio
import hmac
import hashlib
import math
import time
from urllib.parse import urlencode
from typing import Dict, Any, List, Optional, Tuple

import httpx
from core.config.settings import settings
from core.logging import setup_logger
from core.exceptions import (
    ExecutionError, ConfigurationError, OrderNotFoundError, OrderRejectedError, OrderWouldTriggerImmediatelyError,
    ReduceOnlyRejectedError,
)

logger = setup_logger("BinanceREST")

# Number of retry attempts for *transient* failures (timeouts, connection
# errors, 5xx). Order-mutating calls (place/cancel) deliberately do NOT
# retry here — a retried POST /order could double-submit; the OMS is
# responsible for deciding what to do about an ambiguous outcome via
# get_order(), not this client silently retrying a write.
_READ_RETRY_ATTEMPTS = 3
_READ_RETRY_BACKOFF_SECONDS = 0.5

# 429 (Too Many Requests) and 418 (IP auto-banned for repeated 429s) mean
# the request was rejected by Binance's gateway *before* it ever reached
# the matching engine -- nothing was submitted, so retrying is always
# safe, even for place_order/cancel_order, unlike a genuine 5xx/network
# failure whose server-side outcome is ambiguous. This retry is
# unconditional (not gated by the `retryable` param, which only governs
# the *separate* 5xx/network-error retry budget below) and bounded by its
# own counter so it can never loop forever.
#
# This exists because of a real, previously-undiagnosed incident: a
# throttled GET /fapi/v1/algoOrder used to raise a plain ExecutionError
# indistinguishable from Binance's genuine "-2013 Order does not exist",
# which get_order() then reported as None -- "this order doesn't exist"
# -- to OrderManager.resolve_stale_orders(). That function polls *every*
# still-resting bracket order every RECONCILE_INTERVAL_SECONDS for its
# entire lifetime (hours), which is exactly the kind of sustained,
# ever-growing request volume (proportional to open positions) that
# trips a rate limit. When it did, every order being checked in that
# window picked up a "miss" in the same cycle, and after
# _DEAD_CHECK_THRESHOLD consecutive misses got marked EXPIRED in our DB
# even though the order was still live on Binance the whole time --
# confirmed directly against the exchange after the fact. Absorbing the
# 429 here, before it can ever be mistaken for "not found", is what
# actually closes that gap; raising the miss-threshold (already done
# three times before, per resolve_stale_orders()'s own history) only
# delays the same failure, since it never addressed why a rate limit was
# being misread as a business answer in the first place.
_RATE_LIMIT_STATUS_CODES = {429, 418}
_RATE_LIMIT_MAX_RETRIES = 5
_RATE_LIMIT_BACKOFF_SECONDS = 1.0

# Binance's own "no such order" business codes -- distinct from any other
# 4xx (bad params, invalid symbol, etc.), and from the rate-limit codes
# above. Only these mean "confirmed does not exist"; every other error
# means "the request itself was rejected" or "couldn't get an answer",
# which is not evidence the order is gone.
_ORDER_NOT_FOUND_CODES = {-2013, -2011}

# Binance's "nothing of the expected side/size to reduce" business code --
# distinct from every other 4xx. Raised as its own exception (see
# ReduceOnlyRejectedError) since, for a reduce-only order sized to exactly
# match what we believe is open, it is a positive signal the position is
# already flat on the exchange, not just a generic failure.
_REDUCE_ONLY_REJECTED_CODES = {-2022}

# "Order would immediately trigger" -- a stop/take-profit whose trigger price
# is already crossed. Raised as its own OrderRejectedError subclass: for a
# protective order the caller closes at market instead (see
# OrderWouldTriggerImmediatelyError).
_WOULD_TRIGGER_IMMEDIATELY_CODES = {-2021}

# "Timestamp for this request is outside of the recvWindow" -- the request
# was refused before Binance processed it, so re-syncing the clock and
# retrying once is safe even for an order.
_TIMESTAMP_REJECTED_CODES = {-1021}

# How often the offset between this machine's clock and Binance's is
# re-measured (see BinanceRestClient._sync_time).
_TIME_SYNC_EVERY_SECONDS = 30 * 60

# Business codes meaning "this order breaks a rule and was not accepted" --
# the order never reached the book, so the outcome is certain (see
# OrderRejectedError). Deliberately a short, explicit list: anything not
# here stays an ambiguous ExecutionError and goes through reconciliation.
_ORDER_REJECTED_CODES = {
    -1111,  # precision is over the maximum defined for this asset
    -1013,  # filter failure
    -2019,  # margin is insufficient
    -2027,  # exceeded the maximum allowable position at current leverage
    -4003,  # quantity less than or equal to zero
    -4005,  # quantity greater than max quantity
    -4164,  # order's notional must be no smaller than the minimum
}


def _rate_limit_wait_seconds(response: httpx.Response, attempt: int) -> float:
    """Honors Binance's Retry-After header when present, else exponential backoff."""
    retry_after = response.headers.get("Retry-After")
    if retry_after:
        try:
            return max(0.1, float(retry_after))
        except ValueError:
            pass
    return _RATE_LIMIT_BACKOFF_SECONDS * (2 ** (attempt - 1))


def _error_code(response: httpx.Response) -> Optional[int]:
    try:
        return response.json().get("code")
    except Exception:
        return None

# Effective 2025-12-09, Binance migrated conditional order types off the
# regular order endpoint entirely — /fapi/v1/order now rejects them with
# error -4120 ("Order type not supported for this endpoint. Please use
# the Algo Order API endpoints instead."). Confirmed live: every bracket
# order this bot placed after that date silently failed at exactly this
# point. STOP_MARKET/TAKE_PROFIT_MARKET must go through /fapi/v1/algoOrder
# instead — see place_order/cancel_order/get_order below.
_ALGO_ORDER_TYPES = {"STOP_MARKET", "TAKE_PROFIT_MARKET"}

# An algo order's status as the regular order status the OMS knows. TRIGGERED
# means the trigger fired and the market order it creates was sent -- not that
# it filled -- so it's still in progress; that order's fill arrives as an
# ORDER_TRADE_UPDATE under the same client id. It used to read as FILLED, so
# the order went terminal before any price or quantity existed (#11 in
# SAFETY_AUDIT_2026-10-02_REVISED.md). FINISHED is that order done.
_ALGO_STATUS = {"NEW": "NEW", "TRIGGERING": "NEW", "TRIGGERED": "NEW", "FINISHED": "FILLED",
                "CANCELED": "CANCELED", "REJECTED": "REJECTED", "EXPIRED": "EXPIRED"}


def _algo_order_status(algo: dict) -> Optional[str]:
    status = algo.get("algoStatus")
    if status == "FINISHED" and not float(algo.get("actualQty") or 0):
        return "EXPIRED"            # done without executing anything
    return _ALGO_STATUS.get(status, status)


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
        # symbol -> (LOT_SIZE maxQty, MARKET_LOT_SIZE maxQty), filled by the
        # same exchangeInfo load. MARKET orders are capped by the (usually
        # much smaller) MARKET_LOT_SIZE limit.
        self._max_quantities: Dict[str, tuple] = {}

        # (value, monotonic_timestamp) -- see get_total_margin_balance_usd's
        # TTL cache. None until the first successful call.
        self._equity_cache: Optional[tuple] = None

        # Binance's clock minus this machine's, in ms, added to every signed
        # request's timestamp (see _sync_time). A drifting local clock
        # otherwise gets requests refused with -1021.
        self._time_offset_ms = 0
        self._time_synced_at: Optional[float] = None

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

    async def _sync_time(self) -> None:
        """Measures Binance's clock against this machine's (GET /fapi/v1/time,
        corrected for half the round trip). Best-effort: on failure the last
        offset stays in use."""
        try:
            started = time.time()
            server = await self._request("GET", "/fapi/v1/time", {}, signed=False, retryable=True)
            finished = time.time()
            local_mid_ms = (started + finished) / 2 * 1000
            self._time_offset_ms = int(server["serverTime"] - local_mid_ms)
            if abs(self._time_offset_ms) > 1000:
                logger.warning(f"This machine's clock is {self._time_offset_ms / 1000:+.1f}s off Binance's; correcting requests for it.")
        except Exception as e:
            logger.warning(f"Couldn't sync the clock with Binance (keeping offset {self._time_offset_ms} ms): {e}")
        finally:
            self._time_synced_at = time.monotonic()

    async def ping_ms(self) -> float:
        """One round trip to Binance in milliseconds (GET /fapi/v1/ping, the
        lightest public endpoint) -- the dashboard's bot-to-Binance latency.
        Raises on failure; not retried, so a slow or failed try isn't hidden."""
        started = time.perf_counter()
        await self._request("GET", "/fapi/v1/ping", {}, signed=False, retryable=False, quiet=True)
        return (time.perf_counter() - started) * 1000

    def _build_signed_params(self, params: Dict[str, Any]) -> Dict[str, Any]:
        params["timestamp"] = int(time.time() * 1000) + self._time_offset_ms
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

        Raises OrderNotFoundError (a subclass of ExecutionError) instead
        of plain ExecutionError specifically when Binance's response body
        carries one of _ORDER_NOT_FOUND_CODES — a positive confirmation
        the order doesn't exist. Similarly raises ReduceOnlyRejectedError
        for _REDUCE_ONLY_REJECTED_CODES — a positive confirmation there is
        nothing to reduce. Every other 4xx (bad params, unexpected error,
        or a 429/418 that exhausted its own retry budget above) raises
        plain ExecutionError, which callers must NOT treat as evidence of
        nonexistence — see OrderNotFoundError's/ReduceOnlyRejectedError's
        own docstrings.
        """
        if signed:
            self._assert_credentials()

        url = f"{self.base_url}{endpoint}"
        headers = {"X-MBX-APIKEY": self.api_key} if self.api_key else {}
        base_params = {k: v for k, v in (params or {}).items() if k not in ("timestamp", "recvWindow", "signature")}

        client = self._client_or_raise()
        attempts = _READ_RETRY_ATTEMPTS if retryable else 1
        if signed and (self._time_synced_at is None or time.monotonic() - self._time_synced_at > _TIME_SYNC_EVERY_SECONDS):
            await self._sync_time()

        last_error: Optional[Exception] = None
        rate_limit_attempt = 0
        clock_resynced = False
        attempt = 1
        while attempt <= attempts:
            # Signed fresh on EVERY attempt (from a clean copy -- the signer
            # mutates its input): a retry after a 429 backoff or a network
            # error can be 10s+ after the first try, and resending the
            # original timestamp fails with -1021 "outside of the
            # recvWindow". Confirmed live: the drawdown check's balance read
            # hit a 429, waited 9s, then failed -1021 and fell back to the
            # local ledger.
            request_params = self._build_signed_params(dict(base_params)) if signed else dict(base_params)
            try:
                response = await client.request(method, url, params=request_params, headers=headers)

                if response.status_code in _RATE_LIMIT_STATUS_CODES:
                    rate_limit_attempt += 1
                    if rate_limit_attempt > _RATE_LIMIT_MAX_RETRIES:
                        raise ExecutionError(
                            f"Rate limited by Binance on {endpoint} after "
                            f"{_RATE_LIMIT_MAX_RETRIES} retries: {response.text}"
                        )
                    wait = _rate_limit_wait_seconds(response, rate_limit_attempt)
                    logger.warning(
                        f"Binance rate-limited {method} {endpoint} (HTTP {response.status_code}) — "
                        f"retrying in {wait:.1f}s ({rate_limit_attempt}/{_RATE_LIMIT_MAX_RETRIES}). "
                        f"Never treated as 'not found' — see _RATE_LIMIT_STATUS_CODES."
                    )
                    await asyncio.sleep(wait)
                    continue  # retries in place; doesn't consume the `attempts` budget

                response.raise_for_status()
                return response.json()
            except httpx.HTTPStatusError as e:
                log = logger.debug if quiet else logger.error
                log(f"Binance API Error [{e.response.status_code}]: {e.response.text}")
                # 4xx are not transient — don't retry regardless of `retryable`
                # (rate-limit codes never reach here; handled above).
                if e.response.status_code < 500:
                    code = _error_code(e.response)
                    if code in _TIMESTAMP_REJECTED_CODES and signed and not clock_resynced:
                        # Refused before processing (clock drift): re-sync and retry once.
                        clock_resynced = True
                        await self._sync_time()
                        continue
                    if code in _ORDER_NOT_FOUND_CODES:
                        raise OrderNotFoundError(f"API HTTP Error: {e.response.text}")
                    if code in _REDUCE_ONLY_REJECTED_CODES:
                        raise ReduceOnlyRejectedError(f"API HTTP Error: {e.response.text}")
                    if code in _WOULD_TRIGGER_IMMEDIATELY_CODES:
                        raise OrderWouldTriggerImmediatelyError(f"API HTTP Error: {e.response.text}")
                    if code in _ORDER_REJECTED_CODES:
                        raise OrderRejectedError(f"API HTTP Error: {e.response.text}")
                    raise ExecutionError(f"API HTTP Error: {e.response.text}")
                last_error = e
            except httpx.RequestError as e:
                logger.error(f"Network error calling Binance API ({endpoint}), attempt {attempt}/{attempts}: {e}")
                last_error = e

            if attempt < attempts:
                await asyncio.sleep(_READ_RETRY_BACKOFF_SECONDS * attempt)
            attempt += 1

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
            tick_size = step_size = min_notional = lot_max = market_max = None
            for f in s.get("filters", []):
                if f.get("filterType") == "PRICE_FILTER":
                    tick_size = float(f["tickSize"])
                elif f.get("filterType") == "LOT_SIZE":
                    step_size = float(f["stepSize"])
                    lot_max = float(f["maxQty"]) if f.get("maxQty") else None
                elif f.get("filterType") == "MARKET_LOT_SIZE":
                    market_max = float(f["maxQty"]) if f.get("maxQty") else None
                elif f.get("filterType") == "MIN_NOTIONAL":
                    min_notional = float(f["notional"])
            self._symbol_filters[s["symbol"]] = (tick_size, step_size, min_notional)
            self._max_quantities[s["symbol"]] = (lot_max, market_max)

        return self._symbol_filters.get(symbol, (None, None, None))

    async def get_min_notional(self, symbol: str, default: float = 5.0) -> float:
        """The real minimum order notional Binance enforces for this specific
        symbol -- falls back to `default` only if exchangeInfo has no
        MIN_NOTIONAL filter for it (shouldn't normally happen)."""
        _, _, min_notional = await self._get_symbol_filters(symbol)
        return min_notional if min_notional is not None else default

    async def get_max_quantity(self, symbol: str, order_type: str = "MARKET") -> Optional[float]:
        """The largest quantity Binance accepts in one order of this type
        (MARKET_LOT_SIZE for market orders, LOT_SIZE otherwise), or None if
        exchangeInfo doesn't say."""
        await self._get_symbol_filters(symbol)
        lot_max, market_max = self._max_quantities.get(symbol.upper(), (None, None))
        if order_type.upper() == "MARKET":
            limits = [q for q in (lot_max, market_max) if q]
            return min(limits) if limits else None
        return lot_max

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
                # Triggered by the mark price, not the last trade (Binance's
                # default): one stray print on a thin book could set a stop
                # off (#15 in SAFETY_AUDIT_2026-10-02_REVISED.md). priceProtect
                # stays off on purpose -- it holds a trigger back while mark
                # and last price diverge, which is when a stop-loss matters most.
                "workingType": "MARK_PRICE",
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
        except OrderNotFoundError:
            pass  # expected for an algo-type order looked up on the wrong book — fall through

        algo_params = {"symbol": symbol.upper(), "clientAlgoId": client_order_id}
        # quiet: an order that's gone from both books (it just filled, or was
        # already cancelled) is routine for callers, who treat
        # OrderNotFoundError as "already gone" and log any real failure.
        return await self._request("DELETE", "/fapi/v1/algoOrder", algo_params, quiet=True)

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

        Returns None ONLY when both books positively confirm (a real
        OrderNotFoundError, i.e. Binance's -2013/-2011) that the order
        doesn't exist. Any other failure (rate-limit retries exhausted,
        network error, unexpected 4xx/5xx) propagates instead of
        returning None — the caller must not treat "we couldn't get an
        answer" the same as "confirmed gone". Conflating those two was
        the actual root cause of orders getting wrongly marked EXPIRED
        while still genuinely resting on Binance (see
        OrderManager.resolve_stale_orders and _RATE_LIMIT_STATUS_CODES
        above): a throttled algo-book lookup used to raise the same
        plain ExecutionError as a genuine "doesn't exist", so a rate
        limit was silently read as a business answer.
        """
        params = {"symbol": symbol.upper(), "origClientOrderId": client_order_id}
        try:
            return await self._request("GET", "/fapi/v1/order", params, retryable=True, quiet=True)
        except OrderNotFoundError:
            pass  # expected for an algo-type order looked up on the wrong book — fall through

        algo_params = {"symbol": symbol.upper(), "clientAlgoId": client_order_id}
        try:
            algo = await self._request("GET", "/fapi/v1/algoOrder", algo_params, retryable=True)
        except OrderNotFoundError:
            return None

        # Normalize to the same shape a regular order query returns.
        return {
            "orderId": algo.get("actualOrderId") or algo.get("algoId"),
            "clientOrderId": algo.get("clientAlgoId"),
            "status": _algo_order_status(algo),
            "executedQty": algo.get("actualQty") or "0",
            "avgPrice": algo.get("actualPrice") or "0",
        }

    async def get_open_orders(self, symbol: Optional[str] = None) -> List[dict]:
        """
        Every currently-open order for `symbol` (or the whole account if
        omitted), across BOTH the regular order book and the algo
        (conditional) order book. STOP_MARKET/TAKE_PROFIT_MARKET orders
        only ever rest on the algo book (see _ALGO_ORDER_TYPES) -- a
        caller that only checked /fapi/v1/openOrders would never see them
        at all. Confirmed live: this is exactly how 8 resting conditional
        bracket orders went completely invisible to this application (no
        DB row, no dashboard visibility, no reconciliation) -- nothing in
        this codebase called /fapi/v1/openAlgoOrders before.

        Algo entries are normalized to the same shape get_order() already
        produces for a single algo order, so callers (OrderManager.
        reconcile_broker_state) never need to know which book an order
        actually came from.

        /fapi/v1/openAlgoOrders is always queried account-wide (no symbol
        param) and filtered client-side afterward -- unlike the regular
        book, Binance's algo-order-list endpoint isn't confirmed to accept
        a symbol filter, and account-wide is exactly what a full
        reconciliation sweep needs anyway.
        """
        params = {"symbol": symbol.upper()} if symbol else {}
        regular = await self._request("GET", "/fapi/v1/openOrders", params, retryable=True)

        try:
            algo_raw = await self._request("GET", "/fapi/v1/openAlgoOrders", {}, retryable=True)
        except Exception as e:
            # Every take-profit/stop-loss lives on the algo book. Returning the
            # regular book alone made callers act on half the picture: the
            # emergency stop reported success with every bracket still
            # resting, and reconciliation took every bracket for missing.
            raise ExecutionError(f"Couldn't fetch open conditional (algo) orders: {e}") from e
        algo_list = algo_raw if isinstance(algo_raw, list) else algo_raw.get("orders", [])
        if symbol:
            algo_list = [a for a in algo_list if (a.get("symbol") or "").upper() == symbol.upper()]

        normalized_algo = [
            {
                "orderId": a.get("actualOrderId") or a.get("algoId"),
                "clientOrderId": a.get("clientAlgoId"),
                "symbol": a.get("symbol"),
                "side": a.get("side"),
                "type": a.get("orderType") or a.get("type"),
                "status": _algo_order_status(a),
                "stopPrice": a.get("triggerPrice"),
                "reduceOnly": a.get("reduceOnly"),
                "executedQty": a.get("actualQty") or "0",
                "avgPrice": a.get("actualPrice") or "0",
            }
            for a in algo_list
        ]
        return list(regular) + normalized_algo

    async def get_positions(self) -> List[dict]:
        return await self._request("GET", "/fapi/v2/positionRisk", {}, retryable=True)

    async def get_account_modes(self) -> Tuple[bool, Dict[str, str]]:
        """(hedge mode on?, {symbol: "cross" | "isolated"}) -- the account
        settings the bot's order placement and risk math assume."""
        dual = await self._request("GET", "/fapi/v1/positionSide/dual", {}, retryable=True)
        risk = await self.get_positions()
        return bool(dual.get("dualSidePosition")), {p["symbol"]: p.get("marginType", "") for p in risk}

    async def get_account(self) -> dict:
        """Account totals and per-asset margin (maintMargin, marginBalance, ...);
        in single-asset mode the top-level totals cover USDT only."""
        return await self._request("GET", "/fapi/v3/account", {}, retryable=True)

    async def get_multi_assets_mode(self) -> bool:
        """Whether Multi-Assets Mode is on (all margin assets shared as one)."""
        result = await self._request("GET", "/fapi/v1/multiAssetsMargin", {}, retryable=True)
        return bool(result.get("multiAssetsMargin"))

    async def get_account_trades(self, symbol: str, start_time_ms: int) -> List[dict]:
        """This account's fills for `symbol` since start_time_ms (Binance
        caps the window at 7 days), oldest first."""
        params = {"symbol": symbol.upper(), "startTime": int(start_time_ms), "limit": 1000}
        trades = await self._request("GET", "/fapi/v1/userTrades", params, retryable=True)
        return sorted(trades, key=lambda t: t["time"])

    async def get_order_trades(self, symbol: str, order_id: str) -> List[dict]:
        """This account's fills for one order (each with qty, price and
        commission) -- how a fee is recovered for a fill the user-data
        stream never delivered."""
        params = {"symbol": symbol.upper(), "orderId": str(order_id), "limit": 1000}
        return await self._request("GET", "/fapi/v1/userTrades", params, retryable=True)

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

    async def get_income_history(
        self, income_type: str = "FUNDING_FEE", start_time_ms: Optional[int] = None, limit: int = 1000,
    ) -> List[dict]:
        """
        Real account cash-flow events (funding fees by default) from
        GET /fapi/v1/income -- see apps/worker/trading_engine.py's
        _poll_funding_fees, the only caller. Each record's own "tranId"
        is a stable, unique id Binance never reuses, which is what makes
        polling an overlapping/unbounded time window safe: the caller
        stores rows keyed by tranId with ON CONFLICT DO NOTHING, so
        re-fetching the same event twice (e.g. because the last poll's
        watermark was set conservatively) never double-counts it.

        start_time_ms omitted means "as far back as Binance will return"
        -- only used for _poll_funding_fees's very first run, when no
        watermark exists yet; every run after that passes the last
        recorded event's own timestamp.
        """
        params = {"incomeType": income_type, "limit": limit}
        if start_time_ms is not None:
            params["startTime"] = start_time_ms
        return await self._request("GET", "/fapi/v1/income", params, retryable=True)

    # Stablecoins Binance Futures accepts as margin, valued 1:1 with USD —
    # no ticker lookup needed for these.
    _USD_STABLES = {"USDT", "USDC", "BUSD", "FDUSD", "DAI"}

    # How long a get_total_margin_balance_usd() result is reused before
    # re-fetching -- see that method's docstring for why this exists.
    # 5% daily drawdown doesn't need sub-10-second granularity to protect
    # capital, and this number is shared by every caller (a cache hit
    # anywhere satisfies everyone until it expires), so this bounds the
    # REAL worst-case call rate to this endpoint regardless of how many
    # callers exist or how often each one asks.
    _EQUITY_CACHE_TTL_SECONDS = 10.0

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
        every asset explicitly instead, valuing each non-USDT asset at its
        <ASSET>USDT MARK price (/fapi/v1/premiumIndex) -- the price Binance
        itself values collateral and PnL at. It used to count USDC and other
        stables at exactly $1 and price the rest off the last trade, which
        read ~$4 above Binance's own figure on a ~$10.8k account (USDC at
        ~$0.9997, BTC's mark vs last trade). Binance may still apply a
        small collateral discount on top, which isn't published, so the
        two can differ by a little.

        Cached for _EQUITY_CACHE_TTL_SECONDS: this now backs every
        risk-critical equity read (monitor_loop's drawdown check every
        MONITOR_LOOP_INTERVAL_SECONDS=5s, TradingEngine's dynamic-sizing
        snapshot every 60s, the dashboard's /api/portfolio/summary poll
        every 15s from every open tab), and each call costs two real,
        moderately-heavy Binance requests (/fapi/v2/balance +
        /fapi/v1/premiumIndex, the latter returning every symbol's
        mark price). Confirmed live: monitor_loop's 5s cadence alone drove
        this to a 429 rate-limit warning shortly after that equity fix
        shipped -- this was previously a pure local DB read with no
        Binance call at all. The cache means every one of those callers
        shares the same fetch instead of each driving its own.
        """
        if self._equity_cache is not None:
            cached_value, cached_at = self._equity_cache
            if time.monotonic() - cached_at < self._EQUITY_CACHE_TTL_SECONDS:
                return cached_value

        balances = await self._request("GET", "/fapi/v2/balance", {}, retryable=True)
        marks = await self._request("GET", "/fapi/v1/premiumIndex", {}, signed=False, retryable=True)
        mark_by_symbol = {m["symbol"]: float(m["markPrice"]) for m in marks if float(m.get("markPrice") or 0) > 0}

        total_usd = 0.0
        for b in balances:
            value = float(b["crossWalletBalance"]) + float(b["crossUnPnl"])
            if value == 0:
                continue
            asset = b["asset"]
            if asset == "USDT":
                total_usd += value
                continue
            price = mark_by_symbol.get(f"{asset}USDT")
            if price is None and asset in self._USD_STABLES:
                price = 1.0  # a stable with no USDT perpetual to mark it against
            if price is None:
                logger.warning(f"No USDT mark price for margin asset {asset}; excluding ${value:.4f} from total equity")
                continue
            total_usd += value * price

        self._equity_cache = (total_usd, time.monotonic())
        return total_usd

    async def get_real_equity_usd(self) -> float:
        """
        Alias for get_total_margin_balance_usd, named to match
        BrokerClient.get_real_equity_usd's interface -- lets
        database/repository.py's get_risk_equity accept either a full
        LiveBrokerClient/PaperBrokerClient or a bare BinanceRestClient
        (as apps/worker/monitor_loop.py holds, deliberately not a full
        broker -- see its docstring) without a special case.
        """
        return await self.get_total_margin_balance_usd()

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
