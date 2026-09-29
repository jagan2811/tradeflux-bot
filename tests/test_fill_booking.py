"""
Batch 12 (M1 and the §8 crash finding in the 2026-09-29 audit): a fill's
order status and its position change commit together or not at all, and a
fill reported without a price is never booked at 0 -- its price comes from
the account's trade history, or the close is left for trade-history recovery.
"""
import asyncio

import pytest

from core.models.enums import OrderSide, OrderStatus, PositionStatus
from core.models.events import ExecutionReportEvent
from database.models.position import Position
from database.repository import TradingRepository
from tests.test_order_manager_integration import _drain, _entry, _hold_fills, _open_test_position, om  # noqa: F401


def _fill(client_order_id, side, price, qty=1.0, order_id="EX-1"):
    return ExecutionReportEvent(
        order_id=order_id, client_order_id=client_order_id, symbol="BTCUSDT", side=side,
        status=OrderStatus.FILLED, filled_quantity=qty, average_price=price,
    )


async def test_an_entry_fill_that_fails_to_open_its_position_leaves_the_order_unfilled(om, db_session, monkeypatch):
    _hold_fills(om, monkeypatch)                      # the paper broker's own fill never arrives
    outcome = await om.submit_entry(_entry("BTCUSDT"))
    cid = outcome.client_order_id
    real_create = TradingRepository.create_position

    async def crash(self, *args, **kwargs):
        raise RuntimeError("simulated crash while opening the position")

    monkeypatch.setattr(TradingRepository, "create_position", crash)
    with pytest.raises(RuntimeError):
        await om.on_execution_report(_fill(cid, OrderSide.BUY, 100.0))

    repo = TradingRepository(db_session)
    db_session.expire_all()
    order = await repo.get_order_by_client_id(cid)
    assert order.status == OrderStatus.NEW, "the FILLED status must roll back with the failed position write"
    assert om.position_store.get(999, "BTCUSDT") is None

    # Redelivered (the stream again, or reconciliation): now it books normally.
    monkeypatch.setattr(TradingRepository, "create_position", real_create)
    await om.on_execution_report(_fill(cid, OrderSide.BUY, 100.0))
    db_session.expire_all()
    order = await repo.get_order_by_client_id(cid)
    assert order.status == OrderStatus.FILLED and order.position_id is not None
    assert om.position_store.get(999, "BTCUSDT") is not None


async def test_an_exit_fill_that_fails_to_close_its_position_leaves_the_order_open(om, db_session, monkeypatch):
    snap = await _open_test_position(om, om.broker)
    tp_id = f"NXS_EXIT_{snap.id}_TP"

    async def crash(self, *args, **kwargs):
        raise RuntimeError("simulated crash while closing the position")

    monkeypatch.setattr(TradingRepository, "close_position", crash)
    with pytest.raises(RuntimeError):
        await om.on_execution_report(_fill(tp_id, OrderSide.SELL, 110.0))

    db_session.expire_all()
    order = await TradingRepository(db_session).get_order_by_client_id(tp_id)
    position = await db_session.get(Position, snap.id)
    assert order.status == OrderStatus.NEW and position.status == PositionStatus.OPEN


async def test_an_exit_fill_without_a_price_uses_the_price_from_its_trades(om, db_session, monkeypatch):
    snap = await _open_test_position(om, om.broker)
    tp_id = f"NXS_EXIT_{snap.id}_TP"

    async def trades(symbol, start_time_ms):
        return [{"orderId": 777, "qty": "0.4", "price": "109.0"}, {"orderId": 777, "qty": "0.6", "price": "111.0"},
                {"orderId": 555, "qty": "5", "price": "1.0"}]           # someone else's order: ignored

    monkeypatch.setattr(om.broker, "get_account_trades", trades)
    await om.on_execution_report(_fill(tp_id, OrderSide.SELL, 0.0, order_id="777"))

    db_session.expire_all()
    position = await db_session.get(Position, snap.id)
    assert position.status == PositionStatus.CLOSED
    assert position.realized_pnl == pytest.approx(10.2)                 # (110.2 - 100) x 1, not (0 - 100)


async def test_an_exit_fill_with_no_findable_price_is_left_for_recovery(om, db_session, monkeypatch):
    snap = await _open_test_position(om, om.broker)
    tp_id = f"NXS_EXIT_{snap.id}_TP"
    alerts = []

    async def no_trades(symbol, start_time_ms):
        return []

    async def capture(title, message, level="critical"):
        alerts.append(title)

    monkeypatch.setattr(om.broker, "get_account_trades", no_trades)
    monkeypatch.setattr("execution.oms.order_manager.send_alert", capture)
    await om.on_execution_report(_fill(tp_id, OrderSide.SELL, 0.0, order_id="888"))

    db_session.expire_all()
    position = await db_session.get(Position, snap.id)
    order = await TradingRepository(db_session).get_order_by_client_id(tp_id)
    assert position.status == PositionStatus.OPEN and position.realized_pnl == 0.0, "never booked at price 0"
    assert order.status == OrderStatus.FILLED and "no known price" in order.review_reason
    assert "Exit fill price unknown" in alerts
