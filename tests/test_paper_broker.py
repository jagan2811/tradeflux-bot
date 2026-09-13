import asyncio

import pytest

from core.models.enums import OrderStatus, OrderType
from execution.brokers.paper_broker import PaperBrokerClient


async def _drain(broker: PaperBrokerClient):
    """
    Awaits every in-flight scheduled fill/cancel task to completion.

    The trailing asyncio.sleep(0) matters: awaiting an ALREADY-DONE
    task/future resolves synchronously in this asyncio implementation
    without yielding control back to the event loop, so a task's own
    add_done_callback cleanup (task.add_done_callback(set.discard), which
    is scheduled via loop.call_soon() when the task completes) may not
    have run yet by the time gather() returns -- without a real yield
    here, the `while` condition can keep observing the same
    already-finished-but-not-yet-discarded task forever, spinning at full
    CPU with no progress. Confirmed empirically: removing this sleep(0)
    reproduces an infinite busy-loop once cancel_order's execution-report
    emission became a deferred create_task() (see paper_broker.py).
    """
    while broker._background_tasks:
        await asyncio.gather(*list(broker._background_tasks))
        await asyncio.sleep(0)


@pytest.fixture
def broker():
    b = PaperBrokerClient(starting_balance=10000.0)
    b.mock_prices["BTCUSDT"] = 100.0
    events = []

    async def handler(event):
        events.append(event)

    b.set_execution_report_handler(handler)
    b.events = events
    return b


async def test_market_order_fills_and_emits_execution_report(broker):
    await broker.place_order("BTCUSDT", "BUY", "MARKET", 1.0, "test-market-1")
    await _drain(broker)

    assert len(broker.events) == 1
    assert broker.events[0].status == OrderStatus.FILLED
    assert broker.events[0].average_price == 100.0


async def test_stop_market_rests_until_price_triggers(broker):
    # Long position stop-loss: rests below current price, triggers on drop.
    await broker.place_order(
        "BTCUSDT", "SELL", OrderType.STOP_MARKET.value, 1.0, "test-sl-1",
        stop_price=90.0, reduce_only=True,
    )
    assert "test-sl-1" in broker.resting_orders

    broker.update_mock_price("BTCUSDT", 95.0)  # not triggered yet
    await _drain(broker)
    assert "test-sl-1" in broker.resting_orders
    assert not any(e.client_order_id == "test-sl-1" for e in broker.events)

    broker.update_mock_price("BTCUSDT", 89.0)  # triggers
    await _drain(broker)
    assert "test-sl-1" not in broker.resting_orders
    fill_events = [e for e in broker.events if e.client_order_id == "test-sl-1"]
    assert len(fill_events) == 1
    assert fill_events[0].status == OrderStatus.FILLED


async def test_limit_order_rests_until_price_triggers(broker):
    """
    Regression: _is_triggered previously had no branch for LIMIT at all
    (only STOP_MARKET/TAKE_PROFIT_MARKET), so a LIMIT order rested forever
    and never filled in paper mode -- and the resting-order dict never
    even stored the limit price to check against. Found while building
    the Positions tab's "Limit Close Position" feature.
    """
    # A reduce-only LIMIT SELL (closing a long) resting above market price.
    await broker.place_order(
        "BTCUSDT", "SELL", OrderType.LIMIT.value, 1.0, "test-limit-1",
        price=105.0, reduce_only=True,
    )
    assert "test-limit-1" in broker.resting_orders

    broker.update_mock_price("BTCUSDT", 102.0)  # not triggered yet -- below the limit
    await _drain(broker)
    assert "test-limit-1" in broker.resting_orders
    assert not any(e.client_order_id == "test-limit-1" for e in broker.events)

    broker.update_mock_price("BTCUSDT", 106.0)  # triggers -- at or above the limit
    await _drain(broker)
    assert "test-limit-1" not in broker.resting_orders
    fill_events = [e for e in broker.events if e.client_order_id == "test-limit-1"]
    assert len(fill_events) == 1
    assert fill_events[0].status == OrderStatus.FILLED


async def test_oco_bracket_cancels_sibling_on_fill(broker):
    await broker.place_order(
        "BTCUSDT", "SELL", OrderType.STOP_MARKET.value, 1.0, "bracket-sl",
        stop_price=90.0, reduce_only=True, oco_group="pos-1",
    )
    await broker.place_order(
        "BTCUSDT", "SELL", OrderType.TAKE_PROFIT_MARKET.value, 1.0, "bracket-tp",
        stop_price=110.0, reduce_only=True, oco_group="pos-1",
    )
    assert set(broker.resting_orders.keys()) == {"bracket-sl", "bracket-tp"}

    broker.update_mock_price("BTCUSDT", 111.0)  # triggers the TP leg
    await _drain(broker)

    assert broker.resting_orders == {}
    tp_events = [e for e in broker.events if e.client_order_id == "bracket-tp"]
    sl_events = [e for e in broker.events if e.client_order_id == "bracket-sl"]
    assert tp_events[-1].status == OrderStatus.FILLED
    assert sl_events[-1].status == OrderStatus.CANCELED


async def test_cancel_order_removes_resting_order(broker):
    await broker.place_order(
        "BTCUSDT", "SELL", OrderType.STOP_MARKET.value, 1.0, "to-cancel",
        stop_price=90.0, reduce_only=True,
    )
    result = await broker.cancel_order("BTCUSDT", "to-cancel")
    assert result["status"] == OrderStatus.CANCELED.value
    assert "to-cancel" not in broker.resting_orders


async def test_account_balance_reflects_realized_pnl_and_commission(broker):
    await broker.place_order("BTCUSDT", "BUY", "MARKET", 1.0, "entry-1")
    await _drain(broker)

    broker.update_mock_price("BTCUSDT", 110.0)
    await broker.place_order("BTCUSDT", "SELL", "MARKET", 1.0, "exit-1", reduce_only=True)
    await _drain(broker)

    balance = await broker.get_account_balance()
    # +10 gross profit, minus taker fees on both legs
    assert balance["realized_pnl"] == pytest.approx(10.0)
    assert balance["commission_paid"] > 0
    assert balance["equity"] == pytest.approx(10000.0 + 10.0 - balance["commission_paid"])
