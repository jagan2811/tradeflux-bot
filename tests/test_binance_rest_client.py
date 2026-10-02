import time
"""
Unit tests for execution/brokers/binance_rest.py's error/retry handling —
no real network involved (httpx.MockTransport stands in for Binance).

This is the file behind the actual root cause of orders repeatedly going
missing from the dashboard: a rate-limited (429/418) response used to be
indistinguishable from Binance's genuine "-2013 Order does not exist",
so a throttled reconciliation check silently reported a still-resting
bracket order as gone. These tests pin down the fix at its source.
"""
import httpx
import pytest

from core.exceptions import ExecutionError, OrderNotFoundError, ReduceOnlyRejectedError
from execution.brokers.binance_rest import BinanceRestClient


def _client_with_transport(handler) -> BinanceRestClient:
    client = BinanceRestClient()
    client.api_key = "test-key"
    client.api_secret = "test-secret"
    client._client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    client._time_synced_at = time.monotonic()   # skip the clock sync; test_time_sync.py covers it
    return client


async def test_429_is_retried_with_backoff_not_treated_as_an_error(monkeypatch):
    """A rate limit that clears within the retry budget must succeed
    transparently -- the caller never even sees it happened."""
    calls = {"n": 0}

    async def fast_sleep(_seconds):
        pass
    monkeypatch.setattr("execution.brokers.binance_rest.asyncio.sleep", fast_sleep)

    def handler(request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        if calls["n"] < 3:
            return httpx.Response(429, json={"code": -1003, "msg": "Too many requests."})
        return httpx.Response(200, json={"orderId": 1, "status": "NEW"})

    client = _client_with_transport(handler)
    result = await client._request("GET", "/fapi/v1/order", {"symbol": "BTCUSDT"}, retryable=True)

    assert result == {"orderId": 1, "status": "NEW"}
    assert calls["n"] == 3


async def test_429_honors_retry_after_header(monkeypatch):
    waits = []

    async def capture_sleep(seconds):
        waits.append(seconds)
    monkeypatch.setattr("execution.brokers.binance_rest.asyncio.sleep", capture_sleep)

    calls = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        if calls["n"] == 1:
            return httpx.Response(429, headers={"Retry-After": "2.5"}, json={"code": -1003})
        return httpx.Response(200, json={"status": "NEW"})

    client = _client_with_transport(handler)
    await client._request("GET", "/fapi/v1/order", {})

    assert waits == [2.5]


async def test_429_gives_up_after_max_retries_and_raises_plain_execution_error(monkeypatch):
    """Sustained throttling is a real failure -- it must surface as an
    error, but never as OrderNotFoundError (nothing confirmed the order
    is gone; we simply couldn't get an answer)."""
    async def fast_sleep(_seconds):
        pass
    monkeypatch.setattr("execution.brokers.binance_rest.asyncio.sleep", fast_sleep)

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(429, json={"code": -1003, "msg": "Too many requests."})

    client = _client_with_transport(handler)
    with pytest.raises(ExecutionError) as exc_info:
        await client._request("GET", "/fapi/v1/order", {})

    assert not isinstance(exc_info.value, OrderNotFoundError)


async def test_genuine_order_not_found_raises_order_not_found_error(monkeypatch):
    """Binance's real -2013 must be distinguishable from every other
    failure -- this is what get_order() relies on to safely return None
    only when the order is actually confirmed gone."""
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(400, json={"code": -2013, "msg": "Order does not exist."})

    client = _client_with_transport(handler)
    with pytest.raises(OrderNotFoundError):
        await client._request("GET", "/fapi/v1/order", {}, retryable=True, quiet=True)


async def test_reduce_only_rejection_raises_reduce_only_rejected_error(monkeypatch):
    """Binance's real -2022 must be distinguishable from every other
    failure -- this is what OrderManager._reconcile_reduce_only_rejection
    relies on to safely auto-close a stale position only when the broker
    has positively confirmed there's nothing left to reduce."""
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(400, json={"code": -2022, "msg": "ReduceOnly Order is rejected."})

    client = _client_with_transport(handler)
    with pytest.raises(ReduceOnlyRejectedError):
        await client._request("POST", "/fapi/v1/order", {}, retryable=True)


async def test_unrelated_4xx_raises_plain_execution_error_not_order_not_found(monkeypatch):
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(400, json={"code": -1111, "msg": "Precision is over the maximum."})

    client = _client_with_transport(handler)
    with pytest.raises(ExecutionError) as exc_info:
        await client._request("POST", "/fapi/v1/order", {})

    assert not isinstance(exc_info.value, OrderNotFoundError)


async def test_get_order_returns_none_only_when_both_books_confirm_not_found(monkeypatch):
    async def fast_sleep(_seconds):
        pass
    monkeypatch.setattr("execution.brokers.binance_rest.asyncio.sleep", fast_sleep)

    def handler(request: httpx.Request) -> httpx.Response:
        # Both the regular-order and algo-order lookups genuinely say gone.
        return httpx.Response(400, json={"code": -2013, "msg": "Order does not exist."})

    client = _client_with_transport(handler)
    result = await client.get_order("BTCUSDT", "NXS_EXIT_1_SL")

    assert result is None


async def test_get_order_propagates_when_algo_book_lookup_cannot_be_answered(monkeypatch):
    """The actual regression this whole investigation was about: a
    throttled algo-book lookup must NOT come back as "order not found".
    """
    async def fast_sleep(_seconds):
        pass
    monkeypatch.setattr("execution.brokers.binance_rest.asyncio.sleep", fast_sleep)

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/fapi/v1/order":
            # Expected miss for an algo-type order looked up on the wrong book.
            return httpx.Response(400, json={"code": -2013, "msg": "Order does not exist."})
        # The algo book itself is being rate-limited and never recovers
        # within the retry budget -- a real "couldn't check", not a
        # confirmed absence.
        return httpx.Response(429, json={"code": -1003})

    client = _client_with_transport(handler)
    with pytest.raises(ExecutionError) as exc_info:
        await client.get_order("BTCUSDT", "NXS_EXIT_1_SL")

    assert not isinstance(exc_info.value, OrderNotFoundError)


async def test_cancel_order_falls_through_to_algo_book_on_not_found(monkeypatch):
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/fapi/v1/order":
            return httpx.Response(400, json={"code": -2011, "msg": "Unknown order sent."})
        return httpx.Response(200, json={"algoId": 5, "clientAlgoId": "x", "code": "200"})

    client = _client_with_transport(handler)
    result = await client.cancel_order("BTCUSDT", "NXS_EXIT_1_SL")

    assert result["algoId"] == 5


async def test_get_open_orders_merges_regular_and_algo_books(monkeypatch):
    """
    The actual gap behind 8 conditional (STOP_MARKET/TAKE_PROFIT_MARKET)
    orders resting on Binance with zero visibility in this application:
    nothing ever called /fapi/v1/openAlgoOrders. get_open_orders() must
    return BOTH books merged, with algo entries normalized to the same
    shape a regular order has (clientOrderId, status, etc.) -- see
    OrderManager.reconcile_broker_state, which relies on this.
    """
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/fapi/v1/openOrders":
            return httpx.Response(200, json=[
                {"orderId": 1, "clientOrderId": "NXS_abc", "symbol": "BTCUSDT", "status": "NEW"}
            ])
        assert request.url.path == "/fapi/v1/openAlgoOrders"
        return httpx.Response(200, json=[
            {
                "algoId": 999, "clientAlgoId": "NXS_EXIT_1_SL", "symbol": "BTCUSDT",
                "side": "SELL", "orderType": "STOP_MARKET", "algoStatus": "NEW",
                "triggerPrice": "95.0", "reduceOnly": True, "actualQty": "0", "actualPrice": "0",
            },
        ])

    client = _client_with_transport(handler)
    result = await client.get_open_orders()

    assert len(result) == 2
    regular = next(o for o in result if o["clientOrderId"] == "NXS_abc")
    assert regular["status"] == "NEW"
    algo = next(o for o in result if o["clientOrderId"] == "NXS_EXIT_1_SL")
    assert algo["status"] == "NEW"
    assert algo["symbol"] == "BTCUSDT"
    assert algo["stopPrice"] == "95.0"
    assert algo["orderId"] == 999


async def test_get_open_orders_filters_algo_book_by_symbol_client_side(monkeypatch):
    """/fapi/v1/openAlgoOrders is always queried account-wide (not confirmed
    to accept a symbol filter) -- a symbol-scoped call must still only
    return that symbol's algo orders, filtered after the fact."""
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/fapi/v1/openOrders":
            assert dict(request.url.params)["symbol"] == "BTCUSDT"
            return httpx.Response(200, json=[])
        assert request.url.path == "/fapi/v1/openAlgoOrders"
        assert "symbol" not in dict(request.url.params)
        return httpx.Response(200, json=[
            {"algoId": 1, "clientAlgoId": "a", "symbol": "BTCUSDT", "algoStatus": "NEW"},
            {"algoId": 2, "clientAlgoId": "b", "symbol": "ETHUSDT", "algoStatus": "NEW"},
        ])

    client = _client_with_transport(handler)
    result = await client.get_open_orders(symbol="BTCUSDT")

    assert [o["clientOrderId"] for o in result] == ["a"]


async def test_get_open_orders_raises_when_the_algo_book_fails(monkeypatch):
    """Every take-profit/stop-loss lives on the algo book: a failed fetch must
    raise, not quietly return the regular book alone (callers acted on half
    the picture -- the emergency stop reported success with brackets still
    resting)."""
    from core.exceptions import ExecutionError

    async def fast_sleep(_seconds):
        pass
    monkeypatch.setattr("execution.brokers.binance_rest.asyncio.sleep", fast_sleep)

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/fapi/v1/openOrders":
            return httpx.Response(200, json=[{"orderId": 1, "clientOrderId": "x", "symbol": "BTCUSDT", "status": "NEW"}])
        return httpx.Response(500, json={"msg": "internal error"})

    client = _client_with_transport(handler)
    with pytest.raises(ExecutionError, match="conditional"):
        await client.get_open_orders()


async def test_total_margin_balance_usd_is_cached_within_ttl(monkeypatch):
    """
    Regression: get_total_margin_balance_usd() backs every risk-critical
    equity read (monitor_loop's drawdown check every 5s, the dashboard's
    portfolio poll, TradingEngine's dynamic-sizing snapshot), each of
    which used to trigger two real Binance requests per call -- confirmed
    live, this drove a 429 rate-limit warning shortly after the equity
    fix that introduced it shipped. A second call within the TTL must
    reuse the cached result instead of hitting Binance again.
    """
    calls = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        if request.url.path == "/fapi/v2/balance":
            return httpx.Response(200, json=[{"asset": "USDT", "crossWalletBalance": "100.0", "crossUnPnl": "0.0"}])
        return httpx.Response(200, json=[])

    client = _client_with_transport(handler)
    first = await client.get_total_margin_balance_usd()
    second = await client.get_total_margin_balance_usd()

    assert first == pytest.approx(100.0)
    assert second == pytest.approx(100.0)
    assert calls["n"] == 2, "the second call must be served from cache, not two more real requests"


async def test_total_margin_balance_usd_refetches_after_ttl_expires(monkeypatch):
    """Once the cache entry is older than the TTL, the next call must hit
    Binance again rather than serving a stale balance forever."""
    balances = [
        [{"asset": "USDT", "crossWalletBalance": "100.0", "crossUnPnl": "0.0"}],
        [{"asset": "USDT", "crossWalletBalance": "150.0", "crossUnPnl": "0.0"}],
    ]
    calls = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/fapi/v2/balance":
            idx = min(calls["n"], len(balances) - 1)
            return httpx.Response(200, json=balances[idx])
        return httpx.Response(200, json=[])

    client = _client_with_transport(handler)

    fake_now = {"t": 1000.0}
    monkeypatch.setattr("execution.brokers.binance_rest.time.monotonic", lambda: fake_now["t"])

    first = await client.get_total_margin_balance_usd()
    calls["n"] += 1
    fake_now["t"] += client._EQUITY_CACHE_TTL_SECONDS + 1  # advance past the TTL
    second = await client.get_total_margin_balance_usd()

    assert first == pytest.approx(100.0)
    assert second == pytest.approx(150.0), "a stale cache entry must not be served past its TTL"


async def test_retry_after_429_is_signed_with_a_fresh_timestamp(monkeypatch):
    """A retry after a rate-limit backoff must carry a new timestamp and
    signature -- resending the original one fails with -1021 once the
    backoff outlasts Binance's recvWindow (confirmed live after a 9s wait)."""
    clock = {"ms": 1_790_000_000_000}
    seen = []

    async def slow_sleep(seconds):
        clock["ms"] += int(seconds * 1000)
    monkeypatch.setattr("execution.brokers.binance_rest.asyncio.sleep", slow_sleep)
    monkeypatch.setattr("execution.brokers.binance_rest.time.time", lambda: clock["ms"] / 1000)

    def handler(request: httpx.Request) -> httpx.Response:
        q = dict(request.url.params)
        seen.append(q)
        if len(seen) == 1:
            return httpx.Response(429, headers={"Retry-After": "9"}, json={"code": -1003})
        return httpx.Response(200, json=[{"asset": "USDT", "balance": "5000"}])

    client = _client_with_transport(handler)
    result = await client._request("GET", "/fapi/v2/balance", {}, retryable=True)

    assert result == [{"asset": "USDT", "balance": "5000"}]
    first, second = seen
    assert int(second["timestamp"]) - int(first["timestamp"]) >= 9000
    assert second["signature"] != first["signature"]
    assert list(second).count("signature") == 1 and "signature" not in second["signature"]


async def test_callers_params_are_not_mutated_by_signing(monkeypatch):
    params = {"symbol": "BTCUSDT"}
    client = _client_with_transport(lambda request: httpx.Response(200, json={}))
    await client._request("GET", "/fapi/v1/order", params, retryable=True)
    assert params == {"symbol": "BTCUSDT"}


async def test_total_margin_balance_values_assets_at_mark_price(monkeypatch):
    """Non-USDT margin assets are valued at their <ASSET>USDT mark price --
    including USDC, which used to be counted at exactly $1 (reading ~$4
    above Binance's own figure on a ~$10.8k account)."""
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/fapi/v2/balance":
            return httpx.Response(200, json=[
                {"asset": "USDT", "crossWalletBalance": "5000", "crossUnPnl": "0"},
                {"asset": "USDC", "crossWalletBalance": "5000", "crossUnPnl": "0"},
                {"asset": "BTC", "crossWalletBalance": "0.01", "crossUnPnl": "0"},
                {"asset": "FDUSD", "crossWalletBalance": "10", "crossUnPnl": "0"},
            ])
        assert request.url.path == "/fapi/v1/premiumIndex"
        return httpx.Response(200, json=[
            {"symbol": "USDCUSDT", "markPrice": "0.9996"},
            {"symbol": "BTCUSDT", "markPrice": "85000"},
        ])

    client = _client_with_transport(handler)
    total = await client.get_total_margin_balance_usd()
    # 5000 + 5000 * 0.9996 + 0.01 * 85000 + 10 (FDUSD: no USDT mark -> $1)
    assert total == pytest.approx(5000 + 4998 + 850 + 10)


async def test_market_orders_are_limited_by_market_lot_size():
    from execution.brokers.binance_rest import BinanceRestClient
    client = BinanceRestClient()

    async def fake_request(method, endpoint, params, signed=True, retryable=False):
        return {"symbols": [{"symbol": "AIUSDT", "filters": [
            {"filterType": "PRICE_FILTER", "tickSize": "0.00001"},
            {"filterType": "LOT_SIZE", "stepSize": "1", "maxQty": "10000000"},
            {"filterType": "MARKET_LOT_SIZE", "stepSize": "1", "maxQty": "20000"},
            {"filterType": "MIN_NOTIONAL", "notional": "5"},
        ]}]}
    client._request = fake_request

    assert await client.get_max_quantity("AIUSDT", "MARKET") == 20000
    assert await client.get_max_quantity("AIUSDT", "LIMIT") == 10000000
    assert await client.get_max_quantity("NOPEUSDT", "MARKET") is None


async def test_rule_violations_raise_order_rejected():
    from core.exceptions import OrderRejectedError
    client = _client_with_transport(lambda request: httpx.Response(
        400, json={"code": -4005, "msg": "Quantity greater than max quantity."}))
    with pytest.raises(OrderRejectedError):
        await client._request("POST", "/fapi/v1/order", {"symbol": "AIUSDT"})


async def test_would_immediately_trigger_raises_its_own_rejection():
    from core.exceptions import OrderRejectedError, OrderWouldTriggerImmediatelyError
    client = _client_with_transport(lambda request: httpx.Response(
        400, json={"code": -2021, "msg": "Order would immediately trigger."}))
    with pytest.raises(OrderWouldTriggerImmediatelyError) as exc:
        await client._request("POST", "/fapi/v1/algoOrder", {"symbol": "BTCUSDT"})
    assert isinstance(exc.value, OrderRejectedError)  # still a definitive rejection



# --- Algo order statuses (#11 in SAFETY_AUDIT_2026-10-02_REVISED.md) -------------------

@pytest.mark.parametrize("algo, expected", [
    ({"algoStatus": "NEW"}, "NEW"),
    ({"algoStatus": "TRIGGERING"}, "NEW"),
    ({"algoStatus": "TRIGGERED", "actualQty": "0"}, "NEW"),         # its market order is sent, not filled
    ({"algoStatus": "FINISHED", "actualQty": "1.5"}, "FILLED"),
    ({"algoStatus": "FINISHED", "actualQty": "0"}, "EXPIRED"),      # done without executing anything
    ({"algoStatus": "CANCELED"}, "CANCELED"),
    ({"algoStatus": "EXPIRED"}, "EXPIRED"),
])
def test_an_algo_status_maps_to_what_the_order_really_is(algo, expected):
    from execution.brokers.binance_rest import _algo_order_status
    assert _algo_order_status(algo) == expected


async def test_a_triggered_conditional_order_is_still_in_progress():
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/fapi/v1/order":
            return httpx.Response(400, json={"code": -2013, "msg": "Order does not exist."})
        return httpx.Response(200, json={
            "algoId": 7, "clientAlgoId": "NXS_EXIT_1_TP", "algoStatus": "TRIGGERED",
            "actualOrderId": "123", "actualQty": "0", "actualPrice": "0",
        })

    client = _client_with_transport(handler)
    order = await client.get_order("BTCUSDT", "NXS_EXIT_1_TP")
    assert order["status"] == "NEW" and order["orderId"] == "123"


# --- Conditional orders trigger on the mark price (#15 in SAFETY_AUDIT_2026-10-02_REVISED.md) ----

_EXCHANGE_INFO = {"symbols": [{"symbol": "BTCUSDT", "filters": [
    {"filterType": "PRICE_FILTER", "tickSize": "0.10"},
    {"filterType": "LOT_SIZE", "stepSize": "0.001", "maxQty": "1000"},
    {"filterType": "MIN_NOTIONAL", "notional": "5"},
]}]}


def _recording_client(sent):
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/fapi/v1/exchangeInfo":
            return httpx.Response(200, json=_EXCHANGE_INFO)
        sent.append((request.url.path, dict(request.url.params)))
        return httpx.Response(200, json={"algoId": 1, "clientAlgoId": "x", "algoStatus": "NEW", "orderId": 2, "status": "NEW"})
    return _client_with_transport(handler)


@pytest.mark.parametrize("order_type", ["STOP_MARKET", "TAKE_PROFIT_MARKET"])
async def test_a_conditional_order_triggers_on_the_mark_price(order_type):
    sent = []
    await _recording_client(sent).place_order("BTCUSDT", "SELL", order_type, 0.01, "NXS_EXIT_1_SL",
                                              stop_price=95.0, reduce_only=True)
    path, params = sent[0]
    assert path == "/fapi/v1/algoOrder"
    assert params["workingType"] == "MARK_PRICE"
    assert "priceProtect" not in params, "left off: it can hold a stop-loss back in a crash"


async def test_a_regular_order_carries_no_trigger_settings():
    sent = []
    await _recording_client(sent).place_order("BTCUSDT", "SELL", "LIMIT", 0.01, "NXS_EXIT_1_TP",
                                              price=110.0, reduce_only=True)
    path, params = sent[0]
    assert path == "/fapi/v1/order" and "workingType" not in params
