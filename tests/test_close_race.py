"""
A close that loses the race to the position's own take-profit (N6 in
SAFETY_AUDIT_2026-10-02_REVISED.md). Binance refuses the close as reduce-only --
nothing left to reduce -- and the ledger used to close the position with no
P&L, then drop the take-profit's fill report when it arrived. Now the real fill
is booked: from the exit order itself, or failing that the trade history.
"""
import time

import pytest

from core.exceptions import ReduceOnlyRejectedError
from core.models.enums import OrderStatus, OrderType, PositionStatus
from database.models.position import Position
from database.repository import TradingRepository
from tests.test_limit_orders_live import _settle
from tests.test_order_manager_integration import _open_test_position, om  # noqa: F401 -- the fixture


@pytest.fixture
def alerts(monkeypatch):
    titles = []

    async def capture(title, message, level="critical"):
        titles.append(title)

    monkeypatch.setattr("execution.oms.order_manager.send_alert", capture)
    return titles


async def _race(om, monkeypatch, take_profit_filled_at=None, trades=()):
    """Opens a long 1 @ 100 (TP 110, SL 95); Binance then reports it flat --
    its take-profit filled at `take_profit_filled_at` (None: still resting) --
    and refuses the manual close as reduce-only."""
    broker = om.broker
    snap = await _open_test_position(om, broker)
    tp = f"NXS_EXIT_{snap.id}_TP"
    if take_profit_filled_at is not None:
        order = broker.resting_orders.pop(tp)
        broker.order_history[tp] = {**order, "status": "FILLED", "executedQty": "1.0",
                                    "avgPrice": str(take_profit_filled_at)}
    real_place = broker.place_order

    async def refuse_the_close(*args, **kwargs):
        if kwargs.get("order_type") == OrderType.MARKET.value and kwargs.get("reduce_only"):
            raise ReduceOnlyRejectedError('API HTTP Error: {"code":-2022,"msg":"ReduceOnly Order is rejected."}')
        return await real_place(*args, **kwargs)

    async def flat():
        return []

    async def history(symbol, start_time_ms):
        return list(trades)

    monkeypatch.setattr(broker, "place_order", refuse_the_close)
    monkeypatch.setattr(broker, "get_positions", flat)
    monkeypatch.setattr(broker, "get_account_trades", history)
    await om.close_position(snap.id)
    await _settle(broker)
    return snap, tp


async def _rows(db_session, position_id, *client_order_ids):
    db_session.expire_all()
    position = await db_session.get(Position, position_id)
    repo = TradingRepository(db_session)
    return position, [await repo.get_order_by_client_id(c) for c in client_order_ids]


def _close_id(position_id):
    return f"NXS_EXIT_{position_id}_MANUAL"


async def test_a_close_beaten_by_the_take_profit_books_the_take_profits_fill(om, db_session, monkeypatch, alerts):
    snap, tp = await _race(om, monkeypatch, take_profit_filled_at=110.0)

    position, (tp_row, close_row) = await _rows(db_session, snap.id, tp, _close_id(snap.id))
    assert position.status == PositionStatus.CLOSED and position.realized_pnl == pytest.approx(10.0)
    assert tp_row.status == OrderStatus.FILLED
    assert close_row.status == OrderStatus.REJECTED and "own exit order" in close_row.review_reason
    assert om.position_store.get(999, "BTCUSDT") is None
    assert "Stale Position Auto-Closed" not in alerts
    assert f"NXS_EXIT_{snap.id}_SL" not in om.broker.resting_orders, "the stop-loss is cancelled with it"


async def test_failing_that_the_close_is_booked_from_trade_history(om, db_session, monkeypatch, alerts):
    trade = {"side": "SELL", "qty": "1.0", "price": "105", "commission": "0.04", "commissionAsset": "USDT",
             "time": int(time.time() * 1000), "orderId": 777}
    snap, _ = await _race(om, monkeypatch, trades=[trade])

    position, (close_row,) = await _rows(db_session, snap.id, _close_id(snap.id))
    assert position.status == PositionStatus.CLOSED and position.realized_pnl == pytest.approx(5.0 - 0.04)
    assert "trade history" in close_row.review_reason
    assert "Missed Position Close Recovered" in alerts


async def test_with_nothing_to_go_on_it_still_closes_and_says_so(om, db_session, monkeypatch, alerts):
    snap, _ = await _race(om, monkeypatch)

    position, _ = await _rows(db_session, snap.id)
    assert position.status == PositionStatus.CLOSED and position.realized_pnl == pytest.approx(0.0)
    assert "Stale Position Auto-Closed" in alerts
