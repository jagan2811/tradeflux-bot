"""
Cancelling an exit order records how it really ended (N1 in
SAFETY_AUDIT_2026-10-02_REVISED.md). A limit take-profit can fill partly, or
fully, in the moment before a cancel lands. The cancel used to be recorded as
CANCELED without asking, so that fill was lost: its own report arrived for a
CANCELED row and was rejected as out-of-order, and the ledger kept a size the
exchange no longer held.
"""
import pytest

from core.exceptions import OrderNotFoundError
from core.models.enums import OrderSide, OrderStatus, PositionStatus
from core.models.events import ExecutionReportEvent
from database.models.position import Position
from database.repository import TradingRepository
from tests.test_limit_orders_live import _settle, _signal
from tests.test_order_manager_integration import om  # noqa: F401 -- the fixture


async def _open_with_limit_take_profit(om):
    om.limit_take_profit_enabled = True
    await om.submit_entry(_signal())                 # long 1 @ 100, limit TP 110
    await _settle(om.broker)
    snap = om.position_store.get(999, "BTCUSDT")
    return snap, f"NXS_EXIT_{snap.id}_TP"


async def _rows(db_session, position_id, client_order_id):
    db_session.expire_all()
    position = await db_session.get(Position, position_id)
    order = await TradingRepository(db_session).get_order_by_client_id(client_order_id)
    return position, order


def _ended_on_the_exchange(broker, client_order_id, status, filled):
    """The order leaves the paper book as the exchange would have ended it:
    `filled` of it at 110, then cancelled (or fully filled)."""
    order = broker.resting_orders.pop(client_order_id)
    broker.order_history[client_order_id] = {**order, "status": status, "executedQty": str(filled), "avgPrice": "110"}
    return order


async def test_a_take_profit_edit_books_the_part_the_old_take_profit_filled_before_its_cancel(om, db_session, monkeypatch):
    snap, old_tp = await _open_with_limit_take_profit(om)
    broker = om.broker
    real_cancel = broker.cancel_order
    late_reports = []

    async def cancel_after_a_partial_fill(symbol, client_order_id):
        if client_order_id != old_tp:
            return await real_cancel(symbol, client_order_id)
        order = _ended_on_the_exchange(broker, client_order_id, "CANCELED", 0.4)
        # The partial fill's own report is still on its way.
        late_reports.append(ExecutionReportEvent(
            order_id=order["exchange_order_id"], client_order_id=client_order_id, symbol=symbol,
            side=OrderSide.SELL, status=OrderStatus.PARTIALLY_FILLED, filled_quantity=0.4, average_price=110.0,
            last_filled_quantity=0.4, last_filled_price=110.0,
        ))
        return broker.order_history[client_order_id]

    monkeypatch.setattr(broker, "cancel_order", cancel_after_a_partial_fill)
    await om.update_take_profit(snap.id, 120.0)
    for report in late_reports:                      # arrives after the edit, and changes nothing
        await om.on_execution_report(report)
    await _settle(broker)

    assert om.position_store.get(999, "BTCUSDT").size == pytest.approx(0.6)
    position, old = await _rows(db_session, snap.id, old_tp)
    assert position.status == PositionStatus.OPEN and position.size == pytest.approx(0.6)
    assert position.realized_pnl == pytest.approx(4.0)              # 0.4 x (110 - 100)
    assert position.take_profit_price == pytest.approx(120.0)
    assert old.status == OrderStatus.CANCELED and old.filled_quantity == pytest.approx(0.4)


async def test_a_take_profit_that_filled_before_its_cancel_closes_the_position(om, db_session, monkeypatch):
    snap, old_tp = await _open_with_limit_take_profit(om)
    broker = om.broker
    real_cancel = broker.cancel_order

    async def already_filled(symbol, client_order_id):
        if client_order_id != old_tp:
            return await real_cancel(symbol, client_order_id)
        _ended_on_the_exchange(broker, client_order_id, "FILLED", 1.0)
        raise OrderNotFoundError('API HTTP Error: {"code":-2011,"msg":"Unknown order sent."}')

    monkeypatch.setattr(broker, "cancel_order", already_filled)
    await om.update_take_profit(snap.id, 120.0)
    await _settle(broker)

    assert om.position_store.get(999, "BTCUSDT") is None
    position, old = await _rows(db_session, snap.id, old_tp)
    assert position.status == PositionStatus.CLOSED and position.realized_pnl == pytest.approx(10.0)
    assert old.status == OrderStatus.FILLED
    assert not [o for o in broker.resting_orders.values() if o["symbol"] == "BTCUSDT"], \
        "the replacement TP and the SL are cancelled with the position"


async def test_reconciliation_books_an_exit_that_was_cancelled_after_a_partial_fill(om, db_session, monkeypatch):
    snap, old_tp = await _open_with_limit_take_profit(om)
    broker = om.broker
    _ended_on_the_exchange(broker, old_tp, "CANCELED", 0.4)    # no report reached us at all

    _, order = await _rows(db_session, snap.id, old_tp)
    await om._reconcile_one_order(order)

    position, old = await _rows(db_session, snap.id, old_tp)
    assert position.size == pytest.approx(0.6) and position.realized_pnl == pytest.approx(4.0)
    assert old.status == OrderStatus.CANCELED and old.filled_quantity == pytest.approx(0.4)
    assert om.position_store.get(999, "BTCUSDT").size == pytest.approx(0.6)


# --- A partial fill whose report never arrived, on an exit still resting -------------
# (After a dropped fill stream: Binance doesn't replay the events it missed.)

from tests.test_order_manager_integration import scoped_broker_reconciliation  # noqa: E402,F401 -- the fixture


async def test_the_broker_sweep_books_a_missed_partial_fill_on_a_resting_exit(om, db_session, scoped_broker_reconciliation):
    snap, tp = await _open_with_limit_take_profit(om)
    resting = om.broker.resting_orders[tp]
    resting.update(status="PARTIALLY_FILLED", executedQty="0.4", avgPrice="110")

    await om.reconcile_broker_state()
    await om.reconcile_broker_state()                # nothing new: booked once
    position, order = await _rows(db_session, snap.id, tp)
    assert position.size == pytest.approx(0.6) and position.realized_pnl == pytest.approx(4.0)
    assert order.status == OrderStatus.PARTIALLY_FILLED and order.filled_quantity == pytest.approx(0.4)

    resting.update(executedQty="0.7")                # filled more, still resting
    await om.reconcile_broker_state()
    position, order = await _rows(db_session, snap.id, tp)
    assert position.size == pytest.approx(0.3) and position.realized_pnl == pytest.approx(7.0)
    assert om.position_store.get(999, "BTCUSDT").size == pytest.approx(0.3)
