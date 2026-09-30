"""
Batch 13 (M4, M6 in the 2026-09-29 audit): liquidations and auto-deleverage
closes are booked the moment Binance reports them, and a pending entry keeps
blocking its bot until the order's real outcome is known -- including across
an engine restart. (M2, the conditional-order fetch, is covered in
test_binance_rest_client.py.)
"""
from datetime import timedelta

import pytest
from sqlalchemy import text

from core.models.enums import OrderSide, OrderStatus, OrderType, PositionStatus
from core.models.events import ExecutionReportEvent
from core.time_utils import utcnow
from database.models.position import Position
from database.repository import TradingRepository
from execution.oms.position_store import PositionStore, _PENDING_ENTRY_MAX_AGE_SECONDS
from tests.test_order_manager_integration import _drain, _open_test_position, om  # noqa: F401


def _forced_close(client_order_id, qty, price=90.0):
    return ExecutionReportEvent(
        order_id="LIQ-1", client_order_id=client_order_id, symbol="BTCUSDT", side=OrderSide.SELL,
        status=OrderStatus.FILLED, filled_quantity=qty, average_price=price,
    )


@pytest.fixture
def alerts(monkeypatch):
    titles = []

    async def capture(title, message, level="critical"):
        titles.append(title)

    monkeypatch.setattr("execution.oms.order_manager.send_alert", capture)
    return titles


# --- Liquidation / ADL ------------------------------------------------------------

async def test_a_liquidation_closes_the_position_right_away(om, db_session, alerts):
    snap = await _open_test_position(om, om.broker)          # long 1 @ 100

    await om.on_execution_report(_forced_close("autoclose-1790000000001", qty=1.0, price=90.0))
    await _drain(om.broker)

    db_session.expire_all()
    position = await db_session.get(Position, snap.id)
    assert position.status == PositionStatus.CLOSED
    assert position.realized_pnl == pytest.approx(-10.0)
    assert om.position_store.get(999, "BTCUSDT") is None
    order = await TradingRepository(db_session).get_order_by_client_id("autoclose-1790000000001")
    assert order.leg == "LIQUIDATION" and order.status == OrderStatus.FILLED and order.position_id == snap.id
    assert "Position liquidated by Binance: BTCUSDT" in alerts
    remaining = [o for o in await TradingRepository(db_session).get_open_orders(symbol="BTCUSDT") if o.position_id == snap.id]
    assert remaining == [], "the take-profit / stop-loss are cancelled like after any exit"


async def test_a_partial_auto_deleverage_shrinks_the_position(om, db_session, alerts):
    snap = await _open_test_position(om, om.broker)

    await om.on_execution_report(_forced_close("adl_autoclose-77", qty=0.4, price=95.0))

    db_session.expire_all()
    position = await db_session.get(Position, snap.id)
    assert position.status == PositionStatus.OPEN and position.size == pytest.approx(0.6)
    assert position.realized_pnl == pytest.approx(-2.0)       # (95 - 100) x 0.4
    assert om.position_store.get(999, "BTCUSDT").size == pytest.approx(0.6)
    assert "Position auto-deleveraged by Binance: BTCUSDT" in alerts


async def test_other_unknown_fills_are_still_ignored(om, db_session):
    await om.on_execution_report(_forced_close("web_ABC123", qty=1.0))   # e.g. a manual order in the Binance app
    assert await TradingRepository(db_session).get_order_by_client_id("web_ABC123") is None


# --- Pending entries ---------------------------------------------------------------

async def _entry_row(session, client_order_id, status, symbol="ZZPENDUSDT"):
    await session.execute(text("""
        INSERT INTO order_executions (client_order_id, bot_id, strategy_id, symbol, side, order_type, status,
                                      price, quantity, filled_quantity, leg, created_at, updated_at)
        VALUES (:cid, 999, 'TEST', :sym, 'BUY', 'MARKET', CAST(:status AS orderstatus), 2.0, 5.0, 0, 'ENTRY', NOW(), NOW())
    """), {"cid": client_order_id, "sym": symbol, "status": status})
    await session.commit()


async def test_a_marker_is_released_only_once_its_order_is_settled(om, db_session):
    await _entry_row(db_session, "NXS_PEND_SETTLED", "EXPIRED", symbol="ZZPENDAUSDT")
    await _entry_row(db_session, "NXS_PEND_UNKNOWN", "PENDING_NEW", symbol="ZZPENDBUSDT")
    old = utcnow() - timedelta(seconds=_PENDING_ENTRY_MAX_AGE_SECONDS + 60)
    om.position_store._pending[(999, "ZZPENDAUSDT")] = ("NXS_PEND_SETTLED", old)
    om.position_store._pending[(999, "ZZPENDBUSDT")] = ("NXS_PEND_UNKNOWN", old)

    await om._release_settled_pending_markers()

    assert om.position_store.is_flat(999, "ZZPENDAUSDT") is True, "its order expired: released"
    assert om.position_store.is_flat(999, "ZZPENDBUSDT") is False, "outcome unknown: keeps blocking"


async def test_unresolved_entries_keep_blocking_after_an_engine_restart(db_session):
    await _entry_row(db_session, "NXS_PEND_RESTART", "PENDING_NEW")
    store = PositionStore()

    await store.load_from_db()

    assert store.is_flat(999, "ZZPENDUSDT") is False
    assert store.committed_notional({}) == pytest.approx(10.0)          # 2.0 x 5.0 reserved
