"""
Live order types and the BTC-weighted exposure cap (Batch 22, all off by
default): limit entries at the signal price that cancel after a timeout,
limit take-profits, and the cap -- through the real OrderManager against
the paper broker and the test database. Plus the beta tracker.
"""
import asyncio
from datetime import timedelta

import httpx
import numpy as np
import pytest
from sqlalchemy import text

from core.models.enums import OrderSide, OrderStatus, OrderType, PositionStatus
from core.models.events import SignalEvent
from core.time_utils import utcnow
from database.models.position import Position
from database.repository import TradingRepository
from execution.oms.order_manager import LIMIT_ENTRY_TIMEOUT_REASON
from execution.oms.position_store import PositionStore
from risk.beta_tracker import BetaTracker
from tests.test_order_manager_integration import _drain, om  # noqa: F401 -- the fixture


def _signal(price=100.0, qty=1.0, side=OrderSide.BUY):
    return SignalEvent(strategy_id="TEST_STRAT", bot_id=999, symbol="BTCUSDT", side=side,
                       order_type=OrderType.MARKET, suggested_quantity=qty, suggested_price=price)


async def _entry(db_session):
    rows = await TradingRepository(db_session).get_recent_orders(limit=50)
    return [o for o in rows if o.bot_id == 999 and o.leg == "ENTRY"][0]


async def _settle(broker):
    await _drain(broker)
    await asyncio.sleep(0.1)


# --- Limit entries ----------------------------------------------------------------------

async def test_a_limit_entry_rests_at_the_signal_price_and_fills_there_or_better(om, db_session):
    om.limit_entries_enabled = True
    await om.submit_entry(_signal(price=99.0))             # market is 100: rests
    await _settle(om.broker)
    order = await _entry(db_session)
    assert order.order_type == OrderType.LIMIT and order.price == 99.0 and order.status == OrderStatus.NEW
    assert om.position_store.get(999, "BTCUSDT") is None
    assert not om.position_store.is_flat(999, "BTCUSDT")   # holds the slot while it rests

    om.broker.update_mock_price("BTCUSDT", 98.9)
    await _settle(om.broker)
    snap = om.position_store.get(999, "BTCUSDT")
    assert snap is not None and snap.avg_entry_price == pytest.approx(98.9)
    assert snap.take_profit_price is not None               # brackets armed as usual


async def test_a_marketable_limit_entry_fills_at_once(om):
    om.limit_entries_enabled = True
    await om.submit_entry(_signal(price=100.0))
    await _settle(om.broker)
    assert om.position_store.get(999, "BTCUSDT").avg_entry_price == pytest.approx(100.0)


async def test_an_unfilled_limit_entry_is_cancelled_after_its_timeout(om, db_session):
    om.limit_entries_enabled = True
    await om.submit_entry(_signal(price=99.0))
    await _settle(om.broker)
    await om.cancel_expired_limit_entries()                 # too young: left alone
    assert (await _entry(db_session)).status == OrderStatus.NEW

    await db_session.execute(text("UPDATE order_executions SET created_at = created_at - interval '6 minutes' "
                                  "WHERE bot_id = 999 AND leg = 'ENTRY'"))
    await db_session.commit()
    await om.cancel_expired_limit_entries()
    await _settle(om.broker)
    db_session.expire_all()
    order = await _entry(db_session)
    assert order.status == OrderStatus.CANCELED and order.review_reason == LIMIT_ENTRY_TIMEOUT_REASON
    assert om.position_store.is_flat(999, "BTCUSDT")
    assert "BTCUSDT" not in {o["symbol"] for o in await om.broker.get_open_orders()}


async def test_a_partly_filled_limit_entry_opens_the_filled_part_at_timeout_without_an_alert(om, db_session, monkeypatch):
    alerts = []

    async def fake_send_alert(title, message, level="critical"):
        alerts.append(title)

    monkeypatch.setattr("execution.oms.order_manager.send_alert", fake_send_alert)
    om.limit_entries_enabled = True
    await om.submit_entry(_signal(price=99.0))
    await _settle(om.broker)
    order = await _entry(db_session)
    real_get_order = om.broker.get_order

    async def partly_filled(symbol, client_order_id):
        state = await real_get_order(symbol, client_order_id)
        if client_order_id == order.client_order_id:
            return {**state, "status": "CANCELED", "executedQty": "0.4", "avgPrice": "99.0"}
        return state

    monkeypatch.setattr(om.broker, "get_order", partly_filled)
    await db_session.execute(text("UPDATE order_executions SET created_at = created_at - interval '6 minutes' "
                                  "WHERE bot_id = 999 AND leg = 'ENTRY'"))
    await db_session.commit()
    await om.cancel_expired_limit_entries()
    await _settle(om.broker)
    snap = om.position_store.get(999, "BTCUSDT")
    assert snap is not None and snap.size == pytest.approx(0.4)
    assert "Entry Order Partially Filled Then Died" not in alerts


# A limit entry opens its position at its first fill, protected at once, and
# keeps filling into it (OrderManager._grow_entry_position). It used to cancel
# its unfilled rest at the first partial fill -- on the demo's thin books that
# left positions at a median 10% of their intended size (4 Oct 2026).

def _partial_fill(order, qty, price=99.0, status=OrderStatus.PARTIALLY_FILLED, last=None):
    from core.models.events import ExecutionReportEvent
    return ExecutionReportEvent(
        order_id=order.exchange_order_id or "1", client_order_id=order.client_order_id, symbol="BTCUSDT",
        side=OrderSide.BUY, status=status, filled_quantity=qty, average_price=price,
        last_filled_quantity=last if last is not None else qty, last_filled_price=price,
    )


def _exchange_ends_entry(broker, client_order_id, status, filled):
    """The entry leaves the paper book as the exchange ended it: `filled` at 99."""
    order = broker.resting_orders.pop(client_order_id)
    broker.order_history[client_order_id] = {**order, "status": status, "executedQty": str(filled), "avgPrice": "99"}


async def _protective_legs(db_session, position_id):
    db_session.expire_all()
    rows = await TradingRepository(db_session).get_recent_orders(limit=50)
    return sorted((o.leg, o.quantity) for o in rows
                  if o.position_id == position_id and o.leg in ("TP", "SL") and o.status == OrderStatus.NEW)


@pytest.fixture
def resting_entry(om, db_session, monkeypatch):
    """A limit buy resting at 99 (market 100), with bracket resizes applied at once."""
    monkeypatch.setattr(type(om), "BRACKET_RESIZE_DELAY_SECONDS", 0.0)

    async def make():
        om.limit_entries_enabled = True
        await om.submit_entry(_signal(price=99.0))
        await _settle(om.broker)
        return await _entry(db_session)
    return make


async def test_a_partly_filled_limit_entry_is_protected_at_once_and_keeps_working(om, db_session, monkeypatch, resting_entry):
    order = await resting_entry()
    cancels = []
    real_cancel = om.broker.cancel_order

    async def recording_cancel(symbol, client_order_id):
        cancels.append(client_order_id)
        return await real_cancel(symbol, client_order_id)

    monkeypatch.setattr(om.broker, "cancel_order", recording_cancel)
    await om.on_execution_report(_partial_fill(order, 0.4))
    await _settle(om.broker)

    snap = om.position_store.get(999, "BTCUSDT")
    assert snap is not None and snap.size == pytest.approx(0.4) and snap.avg_entry_price == pytest.approx(99.0)
    assert await _protective_legs(db_session, snap.id) == [("SL", pytest.approx(0.4)), ("TP", pytest.approx(0.4))]
    db_session.expire_all()
    entry = await _entry(db_session)
    assert entry.status == OrderStatus.PARTIALLY_FILLED and entry.position_id == snap.id
    assert order.client_order_id not in cancels, "the rest keeps working"


async def test_later_fills_grow_the_position_and_resize_its_protection(om, db_session, resting_entry):
    order = await resting_entry()
    await om.on_execution_report(_partial_fill(order, 0.4))
    await _settle(om.broker)
    await om.on_execution_report(_partial_fill(order, 0.7, price=98.9, last=0.3))
    await _settle(om.broker)
    await om.on_execution_report(_partial_fill(order, 1.0, price=98.8, status=OrderStatus.FILLED, last=0.3))
    await _settle(om.broker)
    await asyncio.sleep(0.3)                          # the batched resize
    await _settle(om.broker)

    snap = om.position_store.get(999, "BTCUSDT")
    assert snap.size == pytest.approx(1.0) and snap.avg_entry_price == pytest.approx(98.8)
    assert await _protective_legs(db_session, snap.id) == [("SL", pytest.approx(1.0)), ("TP", pytest.approx(1.0))]
    db_session.expire_all()
    position = await db_session.get(Position, snap.id)
    assert position.size == pytest.approx(1.0) and position.status == PositionStatus.OPEN
    assert om.position_store.committed_notional(om.mark_prices) == pytest.approx(1.0 * (om.mark_prices.get("BTCUSDT") or 98.8))


async def test_the_working_rest_still_counts_toward_the_exposure_caps(om, db_session, resting_entry):
    order = await resting_entry()
    await om.on_execution_report(_partial_fill(order, 0.4))
    await _settle(om.broker)
    mark = om.mark_prices.get("BTCUSDT") or 99.0
    assert om.position_store.committed_notional(om.mark_prices) == pytest.approx(0.4 * mark + 0.6 * 99.0)


async def test_the_timeout_cancels_the_rest_and_the_position_keeps_what_filled(om, db_session, monkeypatch, resting_entry):
    order = await resting_entry()
    await om.on_execution_report(_partial_fill(order, 0.4))
    await _settle(om.broker)
    real_cancel = om.broker.cancel_order

    async def cancel_after_more_filled(symbol, client_order_id):
        if client_order_id != order.client_order_id:
            return await real_cancel(symbol, client_order_id)
        _exchange_ends_entry(om.broker, client_order_id, "CANCELED", 0.6)
        return {"status": "CANCELED"}

    monkeypatch.setattr(om.broker, "cancel_order", cancel_after_more_filled)
    await db_session.execute(text("UPDATE order_executions SET created_at = created_at - interval '6 minutes' "
                                  "WHERE bot_id = 999 AND leg = 'ENTRY'"))
    await db_session.commit()
    await om.cancel_expired_limit_entries()
    await _settle(om.broker)
    await asyncio.sleep(0.3)
    await _settle(om.broker)

    snap = om.position_store.get(999, "BTCUSDT")
    assert snap.size == pytest.approx(0.6)
    assert await _protective_legs(db_session, snap.id) == [("SL", pytest.approx(0.6)), ("TP", pytest.approx(0.6))]
    db_session.expire_all()
    assert (await _entry(db_session)).status == OrderStatus.CANCELED
    mark = om.mark_prices.get("BTCUSDT") or 99.0
    assert om.position_store.committed_notional(om.mark_prices) == pytest.approx(0.6 * mark), "reservation released"


async def test_a_take_profit_closing_the_position_cancels_the_working_entry(om, db_session, monkeypatch, resting_entry):
    order = await resting_entry()
    await om.on_execution_report(_partial_fill(order, 0.4))
    await _settle(om.broker)
    snap = om.position_store.get(999, "BTCUSDT")
    [tp] = [o for o in await TradingRepository(db_session).get_recent_orders(limit=50)
            if o.position_id == snap.id and o.leg == "TP"]
    from core.models.events import ExecutionReportEvent
    await om.on_execution_report(ExecutionReportEvent(
        order_id=tp.exchange_order_id or "2", client_order_id=tp.client_order_id, symbol="BTCUSDT", side=OrderSide.SELL,
        status=OrderStatus.FILLED, filled_quantity=0.4, average_price=tp.price, last_filled_quantity=0.4,
        last_filled_price=tp.price,
    ))
    await _settle(om.broker)

    assert om.position_store.get(999, "BTCUSDT") is None
    db_session.expire_all()
    assert (await _entry(db_session)).status == OrderStatus.CANCELED, "no fills into a closed position"


async def test_a_market_entrys_partial_fill_is_left_to_finish(om, db_session, monkeypatch):
    await om.submit_entry(_signal())
    order = await _entry(db_session)
    await TradingRepository(db_session).update_order(order.client_order_id, status=OrderStatus.NEW)
    cancels = []

    async def recording_cancel(symbol, client_order_id):
        cancels.append(client_order_id)

    monkeypatch.setattr(om.broker, "cancel_order", recording_cancel)
    await om.on_execution_report(_partial_fill(order, 0.4))
    assert cancels == []


# An entry sent as the emergency stop is pressed doesn't rest on (#12 in
# SAFETY_AUDIT_2026-10-02_REVISED.md).

async def test_an_entry_sent_as_the_stop_is_pressed_is_cancelled_at_once(om, db_session, monkeypatch):
    kill_switch = om.risk_manager.kill_switch
    om.limit_entries_enabled = True
    real_place = om.broker.place_order

    async def stop_pressed_while_sending(*args, **kwargs):
        ack = await real_place(*args, **kwargs)
        kill_switch.is_active = True                  # pressed after the check, before the ack came back
        return ack

    monkeypatch.setattr(om.broker, "place_order", stop_pressed_while_sending)
    try:
        await om.submit_entry(_signal(price=99.0))    # market is 100: would rest
        await _settle(om.broker)
        entry = await _entry(db_session)
        assert entry.status == OrderStatus.CANCELED
        assert entry.client_order_id not in om.broker.resting_orders
        assert om.position_store.is_flat(999, "BTCUSDT")
    finally:
        kill_switch.is_active = False


async def test_while_stopped_the_sweep_cancels_resting_entries_at_once(om, db_session):
    kill_switch = om.risk_manager.kill_switch
    om.limit_entries_enabled = True
    await om.submit_entry(_signal(price=99.0))        # rests, well inside its timeout
    await _settle(om.broker)
    kill_switch.is_active = True
    try:
        await om.cancel_expired_limit_entries()
        await _settle(om.broker)
        db_session.expire_all()
        entry = await _entry(db_session)
        assert entry.status == OrderStatus.CANCELED and entry.review_reason == "cancelled: emergency stop active"
        assert entry.client_order_id not in om.broker.resting_orders
    finally:
        kill_switch.is_active = False


async def test_the_emergency_stop_cancels_a_resting_limit_entry(om, db_session):
    kill_switch = om.risk_manager.kill_switch
    kill_switch.attach_order_manager(om)
    om.limit_entries_enabled = True
    await om.submit_entry(_signal(price=99.0))
    await _settle(om.broker)
    await kill_switch.halt()
    await _settle(om.broker)
    db_session.expire_all()
    assert (await _entry(db_session)).status == OrderStatus.CANCELED
    assert om.position_store.is_flat(999, "BTCUSDT")
    kill_switch.reset()


async def test_market_entries_stay_the_default(om, db_session):
    assert om.limit_entries_enabled is False and om.limit_take_profit_enabled is False
    assert om.btc_exposure_cap_pct is None
    await om.submit_entry(_signal())
    await _settle(om.broker)
    assert (await _entry(db_session)).order_type == OrderType.MARKET


# --- Limit take-profits -----------------------------------------------------------------------

async def _tp_orders(db_session, position_id):
    rows = await TradingRepository(db_session).get_recent_orders(limit=50)
    return [o for o in rows if o.position_id == position_id and o.leg == "TP"]


async def test_a_limit_take_profit_rests_at_its_price_and_closes_the_position(om, db_session):
    om.limit_take_profit_enabled = True
    await om.submit_entry(_signal())
    await _settle(om.broker)
    snap = om.position_store.get(999, "BTCUSDT")
    tp = (await _tp_orders(db_session, snap.id))[0]
    assert tp.order_type == OrderType.LIMIT and tp.price == pytest.approx(110.0)
    resting = {o["client_order_id"]: o for o in await om.broker.get_open_orders()}[tp.client_order_id]
    assert resting["price"] == pytest.approx(110.0) and resting["reduce_only"] is True

    om.broker.update_mock_price("BTCUSDT", 110.5)
    await _settle(om.broker)
    assert om.position_store.get(999, "BTCUSDT") is None


async def test_the_naked_position_guard_rearms_a_limit_take_profit(om, db_session):
    om.limit_take_profit_enabled = True
    await om.submit_entry(_signal())
    await _settle(om.broker)
    snap = om.position_store.get(999, "BTCUSDT")
    tp = (await _tp_orders(db_session, snap.id))[0]
    await om.broker.cancel_order("BTCUSDT", tp.client_order_id)
    await _settle(om.broker)

    await om.guard_naked_positions()
    await _settle(om.broker)
    db_session.expire_all()
    live = [o for o in await _tp_orders(db_session, snap.id) if o.status == OrderStatus.NEW]
    assert len(live) == 1 and live[0].order_type == OrderType.LIMIT


# --- BTC-weighted exposure cap ---------------------------------------------------------------

class _Betas:
    def __init__(self, betas):
        self.betas = betas

    def beta(self, symbol):
        return self.betas.get(symbol)


async def test_the_exposure_cap_blocks_an_entry_past_it(om, monkeypatch):
    async def baseline():
        return 10_000.0

    monkeypatch.setattr(om, "_get_daily_equity_baseline", baseline)
    om.beta_tracker = _Betas({"BTCUSDT": 1.0})
    om.btc_exposure_cap_pct = 0.5                           # $50: a $100 entry doesn't fit
    outcome = await om.submit_entry(_signal())
    assert outcome.blocked_reason == ("risk: BTC-weighted exposure would go from 0.0% to 1.0% of equity "
                                      "with this $100 entry, over the 0.5% cap")
    assert om.position_store.is_flat(999, "BTCUSDT")

    om.btc_exposure_cap_pct = 5.0                           # $500
    outcome = await om.submit_entry(_signal())
    assert outcome.client_order_id is not None


def test_committed_exposures_count_open_pending_and_external_with_their_side():
    store = PositionStore()
    store.mark_pending(1, "ETHUSDT", "c1", notional=200.0, side=-1)
    store.external_positions["SOLUSDT"] = (-2.0, 50.0)
    assert sorted(store.committed_exposures({"SOLUSDT": 60.0})) == [("ETHUSDT", -1, 200.0), ("SOLUSDT", -1, 120.0)]
    store.clear_pending(1, "ETHUSDT", "c1")
    assert store.committed_exposures({}) == [("SOLUSDT", -1, 100.0)]


# --- Beta tracker ----------------------------------------------------------------------------

def _klines(closes, end_ms):
    hour = 3_600_000
    start = end_ms - (len(closes) + 1) * hour
    return [[start + i * hour, "0", "0", "0", str(c), "0", start + (i + 1) * hour - 1] for i, c in enumerate(closes)]


async def test_the_beta_tracker_measures_betas_and_then_fetches_only_new_hours(monkeypatch):
    rng = np.random.default_rng(1)
    btc = 100 * np.exp(np.cumsum(rng.normal(0, 0.01, 721)))
    coin = np.exp(2 * np.log(btc))
    now_ms = int(utcnow().timestamp() * 1000)
    limits = []

    def handler(request):
        symbol, limit = request.url.params["symbol"], int(request.url.params["limit"])
        limits.append((symbol, limit))
        series = btc if symbol == "BTCUSDT" else coin
        return httpx.Response(200, json=_klines(series[-limit:], now_ms), headers={"x-mbx-used-weight-1m": "50"})

    tracker = BetaTracker("https://example.test", lambda: ["COINUSDT"], transport=httpx.MockTransport(handler))
    monkeypatch.setattr(BetaTracker, "REQUEST_GAP_SECONDS", 0)
    assert await tracker.refresh()
    assert tracker.beta("COINUSDT") == pytest.approx(2.0, abs=1e-6)
    assert tracker.status()["coins"] == 2 and limits[0][1] == 721
    limits.clear()
    assert await tracker.refresh()
    assert all(limit <= 4 for _, limit in limits)           # only the latest hours


async def test_the_beta_tracker_stops_at_a_rate_limit_and_keeps_its_betas(monkeypatch):
    def handler(request):
        return httpx.Response(429)

    tracker = BetaTracker("https://example.test", lambda: ["COINUSDT"], transport=httpx.MockTransport(handler))
    monkeypatch.setattr(BetaTracker, "REQUEST_GAP_SECONDS", 0)
    tracker.betas = {"COINUSDT": 1.3}
    assert await tracker.refresh() is False
    assert tracker.beta("COINUSDT") == 1.3 and "rate limited" in tracker.last_error


# --- Settings API ----------------------------------------------------------------------------

async def test_the_settings_endpoints_save_each_control(db_session, monkeypatch):
    from apps.api.api_server import app
    from core.config.settings import settings
    monkeypatch.setattr(settings, "INTERNAL_API_KEY", "test-key")
    transport = httpx.ASGITransport(app=app, client=("127.0.0.1", 50000))
    async with httpx.AsyncClient(transport=transport, base_url="http://test", headers={"X-API-Key": "test-key"}) as client:
        try:
            body = (await client.post("/api/settings/order-execution", json={"limit_entries_enabled": True})).json()
            assert body["limit_entries_enabled"] is True and body["limit_take_profit_enabled"] is False
            body = (await client.post("/api/settings/order-execution", json={"limit_entry_timeout_minutes": 8})).json()
            assert body["limit_entries_enabled"] is True and body["limit_entry_timeout_minutes"] == 8
            assert set(body["last_24h"]) == {"placed", "filled", "cancelled"}
            assert (await client.post("/api/settings/order-execution", json={"limit_entry_timeout_minutes": 99})).status_code == 422
            hour = (await client.post("/api/settings/order-execution", json={"limit_entry_timeout_minutes": 60})).json()
            assert hour["limit_entry_timeout_minutes"] == 60
            assert (await client.post("/api/settings/order-execution", json={"limit_entry_timeout_minutes": 61})).status_code == 422
            body = (await client.post("/api/settings/exposure-cap", json={"enabled": True, "cap_pct": 30})).json()
            assert body["enabled"] is True and body["cap_pct"] == 30
            denied = await client.post("/api/settings/exposure-cap", json={"enabled": False}, headers={"X-API-Key": "wrong"})
            assert denied.status_code == 401
        finally:
            await db_session.execute(text(
                "DELETE FROM system_flags WHERE key IN ('limit_entries_enabled', 'limit_take_profit_enabled', 'btc_exposure_cap_enabled')"))
            await db_session.execute(text(
                "DELETE FROM system_settings WHERE key IN ('limit_entry_timeout_minutes', 'btc_exposure_cap_pct')"))
            await db_session.commit()
