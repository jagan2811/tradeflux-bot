"""
Unit tests for risk/kill_switch.py -- specifically the algo-book-aware
emergency stop fix. Previously EmergencyKillSwitch.trigger_emergency_stop
only called cancel_all_orders(), which on Binance Futures is DELETE
/fapi/v1/allOpenOrders -- the REGULAR order book's bulk-cancel endpoint
only. Every SL/TP bracket this app places lives on the separate algo
order book, which has no equivalent bulk-cancel call, so an "emergency
stop" never actually touched a single resting bracket order. These tests
use a minimal fake broker (no DB, no real network) to verify the fixed
behavior directly against the BrokerClient contract.
"""
from core.models.enums import ExitReason
from risk.kill_switch import EmergencyKillSwitch


class _FakeBroker:
    def __init__(self, open_orders, fail_get_open_orders=False, fail_cancel_ids=None):
        self._open_orders = open_orders
        self._fail_get_open_orders = fail_get_open_orders
        self._fail_cancel_ids = fail_cancel_ids or set()
        self.cancelled = []
        self.cancel_all_called_for = []

    async def get_open_orders(self, symbol=None):
        if self._fail_get_open_orders:
            raise RuntimeError("simulated network failure listing open orders")
        if symbol:
            return [o for o in self._open_orders if o["symbol"] == symbol]
        return self._open_orders

    async def cancel_order(self, symbol, client_order_id):
        if client_order_id in self._fail_cancel_ids:
            raise RuntimeError(f"simulated cancel failure for {client_order_id}")
        self.cancelled.append(client_order_id)
        return {"status": "CANCELED"}

    async def cancel_all_orders(self, symbol):
        self.cancel_all_called_for.append(symbol)
        return []


class _FakeOrderManager:
    def __init__(self):
        self.flatten_calls = []

    async def flatten_all_positions(self, reason):
        self.flatten_calls.append(reason)


async def test_emergency_stop_cancels_both_regular_and_algo_orders():
    broker = _FakeBroker(open_orders=[
        {"symbol": "BTCUSDT", "clientOrderId": "regular-limit-1", "type": "LIMIT"},
        {"symbol": "BTCUSDT", "clientOrderId": "algo-sl-1", "type": "STOP_MARKET"},
        {"symbol": "BTCUSDT", "clientOrderId": "algo-tp-1", "type": "TAKE_PROFIT_MARKET"},
    ])
    kill_switch = EmergencyKillSwitch(broker)

    await kill_switch.trigger_emergency_stop(["BTCUSDT"])

    assert set(broker.cancelled) == {"regular-limit-1", "algo-sl-1", "algo-tp-1"}
    # The old regular-book-only bulk endpoint is a fallback only -- not
    # relied on when get_open_orders() succeeds.
    assert broker.cancel_all_called_for == []
    assert kill_switch.is_active is True


async def test_emergency_stop_only_touches_the_requested_symbol():
    broker = _FakeBroker(open_orders=[
        {"symbol": "BTCUSDT", "clientOrderId": "btc-order", "type": "STOP_MARKET"},
        {"symbol": "ETHUSDT", "clientOrderId": "eth-order", "type": "STOP_MARKET"},
    ])
    kill_switch = EmergencyKillSwitch(broker)

    await kill_switch.trigger_emergency_stop(["BTCUSDT"])

    assert broker.cancelled == ["btc-order"]


async def test_emergency_stop_falls_back_to_bulk_cancel_when_listing_orders_fails():
    """
    If the broker's open-order list can't even be fetched, fall back to
    the regular-book bulk cancel rather than cancelling nothing at all --
    strictly worse than the primary path (misses algo orders) but better
    than a total no-op during an emergency stop.
    """
    broker = _FakeBroker(open_orders=[], fail_get_open_orders=True)
    kill_switch = EmergencyKillSwitch(broker)

    await kill_switch.trigger_emergency_stop(["BTCUSDT"])

    assert broker.cancel_all_called_for == ["BTCUSDT"]


async def test_emergency_stop_continues_cancelling_remaining_orders_after_one_failure():
    broker = _FakeBroker(
        open_orders=[
            {"symbol": "BTCUSDT", "clientOrderId": "will-fail", "type": "LIMIT"},
            {"symbol": "BTCUSDT", "clientOrderId": "will-succeed", "type": "STOP_MARKET"},
        ],
        fail_cancel_ids={"will-fail"},
    )
    kill_switch = EmergencyKillSwitch(broker)

    # Must not raise -- a single order's cancel failure must not abort the
    # rest of the emergency stop (including flattening positions).
    await kill_switch.trigger_emergency_stop(["BTCUSDT"])

    assert broker.cancelled == ["will-succeed"]


async def test_emergency_stop_with_no_open_orders_is_a_clean_no_op():
    broker = _FakeBroker(open_orders=[])
    kill_switch = EmergencyKillSwitch(broker)

    await kill_switch.trigger_emergency_stop(["BTCUSDT"])

    assert broker.cancelled == []
    assert broker.cancel_all_called_for == []


async def test_emergency_stop_still_flattens_positions_when_order_manager_attached():
    broker = _FakeBroker(open_orders=[])
    kill_switch = EmergencyKillSwitch(broker)
    om = _FakeOrderManager()
    kill_switch.attach_order_manager(om)

    await kill_switch.trigger_emergency_stop(["BTCUSDT"])

    assert om.flatten_calls == [ExitReason.KILL_SWITCH]


async def test_emergency_stop_without_order_manager_still_cancels_orders():
    """
    attach_order_manager() may not have been called (e.g. a standalone
    script constructing EmergencyKillSwitch directly) -- order cancellation
    must still happen even though positions can't be flattened in that case.
    """
    broker = _FakeBroker(open_orders=[
        {"symbol": "BTCUSDT", "clientOrderId": "algo-sl-1", "type": "STOP_MARKET"},
    ])
    kill_switch = EmergencyKillSwitch(broker)

    await kill_switch.trigger_emergency_stop(["BTCUSDT"])

    assert broker.cancelled == ["algo-sl-1"]


def test_reset_deactivates_kill_switch():
    kill_switch = EmergencyKillSwitch(_FakeBroker(open_orders=[]))
    kill_switch.is_active = True
    kill_switch.reset()
    assert kill_switch.is_active is False
