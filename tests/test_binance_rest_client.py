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
