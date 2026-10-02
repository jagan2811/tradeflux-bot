"""
Take-profit/stop-loss edits on the wrong side of the market (#3 in
SAFETY_AUDIT_2026-10-02_REVISED.md). With limit take-profits on, a long's
take-profit typed below the price became a marketable reduce-only sell limit
and closed the position at once; nothing checked the side. Now the rule
(risk/position_rules.py exit_price_problem) is checked by the engine before
anything is sent, and by the API before the request is queued.
"""
import httpx
import pytest
from sqlalchemy import text

from core.models.enums import OrderStatus, OrderType, PositionSide, PositionStatus
from database.models.position import Position
from database.repository import TradingRepository
from risk.position_rules import exit_price_problem
from tests.test_limit_orders_live import _settle, _signal, _tp_orders
from tests.test_order_manager_integration import om  # noqa: F401 -- the fixture


# --- The rule ---------------------------------------------------------------------------------

@pytest.mark.parametrize("leg, is_long, new_price, allowed", [
    ("TP", True, 101.0, True), ("TP", True, 100.0, False), ("TP", True, 99.0, False),
    ("SL", True, 99.0, True), ("SL", True, 100.0, False), ("SL", True, 101.0, False),
    ("TP", False, 99.0, True), ("TP", False, 100.0, False), ("TP", False, 101.0, False),
    ("SL", False, 101.0, True), ("SL", False, 100.0, False), ("SL", False, 99.0, False),
])
def test_an_exit_price_must_be_on_its_own_side_of_the_current_price(leg, is_long, new_price, allowed):
    problem = exit_price_problem(leg, is_long, new_price, 100.0)
    assert (problem is None) == allowed
    if problem:
        assert "would close the position right away" in problem


def test_the_message_says_which_side_and_the_price():
    assert exit_price_problem("TP", True, 7.9, 8.85) == (
        "For a long, the take-profit must be above the current price (8.85). "
        "7.9 would close the position right away."
    )


@pytest.mark.parametrize("current", [None, 0.0])
def test_an_unknown_price_is_left_to_the_caller(current):
    assert exit_price_problem("TP", True, 1.0, current) is None


# --- The engine -------------------------------------------------------------------------------

async def _open(om, db_session):
    await om.submit_entry(_signal())                 # long 1 @ 100, TP 110, SL 95
    await _settle(om.broker)
    return om.position_store.get(999, "BTCUSDT")


async def _position(db_session, position_id):
    db_session.expire_all()
    return await db_session.get(Position, position_id)


async def test_a_wrong_side_limit_take_profit_edit_is_refused_and_the_position_stays_open(om, db_session):
    om.limit_take_profit_enabled = True
    snap = await _open(om, db_session)
    await TradingRepository(db_session).request_take_profit_update(snap.id, new_price=99.0)

    await om.update_take_profit(snap.id, 99.0)       # market is 100: this sell limit would fill at once
    await _settle(om.broker)

    assert om.position_store.get(999, "BTCUSDT") is not None, "the position must not be closed"
    tps = await _tp_orders(db_session, snap.id)
    assert [(o.price, o.status) for o in tps] == [(pytest.approx(110.0), OrderStatus.NEW)], "nothing new sent"
    position = await _position(db_session, snap.id)
    assert position.status == PositionStatus.OPEN and position.take_profit_price == pytest.approx(110.0)
    assert position.pending_take_profit_price is None
    error = position.exit_edit_errors["TP"]
    assert error["price"] == 99.0 and error["code"] is None
    assert error["message"].startswith("For a long, the take-profit must be above the current price (100)")


async def test_a_wrong_side_stop_loss_edit_is_refused_before_sending(om, db_session, monkeypatch):
    snap = await _open(om, db_session)
    sent = []
    real_place = om.broker.place_order

    async def recording_place(*args, **kwargs):
        sent.append(kwargs.get("order_type"))
        return await real_place(*args, **kwargs)

    monkeypatch.setattr(om.broker, "place_order", recording_place)
    await om.update_stop_loss(snap.id, 105.0)        # above the price for a long

    assert sent == []
    position = await _position(db_session, snap.id)
    assert position.stop_loss_price == pytest.approx(95.0)
    assert "stop-loss must be below the current price" in position.exit_edit_errors["SL"]["message"]


async def test_a_limit_take_profit_edit_waits_for_a_known_price(om, db_session):
    om.limit_take_profit_enabled = True
    snap = await _open(om, db_session)
    om.mark_prices.pop("BTCUSDT")

    await om.update_take_profit(snap.id, 120.0)

    assert len(await _tp_orders(db_session, snap.id)) == 1
    position = await _position(db_session, snap.id)
    assert position.take_profit_price == pytest.approx(110.0)
    assert "isn't known yet" in position.exit_edit_errors["TP"]["message"]


async def test_a_right_side_limit_take_profit_edit_still_moves_it(om, db_session):
    om.limit_take_profit_enabled = True
    snap = await _open(om, db_session)

    await om.update_take_profit(snap.id, 120.0)
    await _settle(om.broker)

    live = [o for o in await _tp_orders(db_session, snap.id) if o.status == OrderStatus.NEW]
    assert [(o.order_type, o.price) for o in live] == [(OrderType.LIMIT, pytest.approx(120.0))]
    position = await _position(db_session, snap.id)
    assert position.take_profit_price == pytest.approx(120.0) and not position.exit_edit_errors


# --- The API ----------------------------------------------------------------------------------

_BOT = 998   # not 999: the om fixture wipes that bot's rows


@pytest.fixture
async def api(db_session, monkeypatch):
    from apps.api.api_server import app
    from core.config.settings import settings
    monkeypatch.setattr(settings, "INTERNAL_API_KEY", "test-key")

    async def cleanup():
        await db_session.execute(text("DELETE FROM positions WHERE bot_id = :bot"), {"bot": _BOT})
        await db_session.execute(text("DELETE FROM live_prices WHERE symbol = 'EXITTESTUSDT'"))
        await db_session.commit()

    await cleanup()
    position = await TradingRepository(db_session).create_position({
        "bot_id": _BOT, "strategy_id": "TEST_STRAT", "symbol": "EXITTESTUSDT", "side": PositionSide.LONG,
        "size": 1.0, "avg_entry_price": 100.0, "take_profit_price": 110.0, "stop_loss_price": 95.0,
        "status": PositionStatus.OPEN,
    })
    transport = httpx.ASGITransport(app=app, client=("127.0.0.1", 50000))
    async with httpx.AsyncClient(transport=transport, base_url="http://test", headers={"X-API-Key": "test-key"}) as c:
        yield c, position.id
    await cleanup()


async def _set_price(db_session, price):
    await TradingRepository(db_session).update_live_price("EXITTESTUSDT", price)
    await db_session.commit()


async def _pending(db_session, position_id):
    db_session.expire_all()
    position = await db_session.get(Position, position_id)
    return position.pending_take_profit_price, position.pending_stop_loss_price


async def test_the_api_refuses_a_wrong_side_edit_without_queueing_it(api, db_session):
    c, position_id = api
    await _set_price(db_session, 100.0)

    tp = await c.post(f"/api/positions/{position_id}/take-profit", json={"take_profit_price": 99.0})
    sl = await c.post(f"/api/positions/{position_id}/stop-loss", json={"stop_loss_price": 101.0})

    assert tp.status_code == 400 and "take-profit must be above the current price (100)" in tp.json()["detail"]
    assert sl.status_code == 400 and "stop-loss must be below the current price (100)" in sl.json()["detail"]
    assert await _pending(db_session, position_id) == (None, None)


async def test_the_api_queues_a_right_side_edit(api, db_session):
    c, position_id = api
    await _set_price(db_session, 100.0)

    assert (await c.post(f"/api/positions/{position_id}/take-profit", json={"take_profit_price": 120.0})).status_code == 200
    assert (await c.post(f"/api/positions/{position_id}/stop-loss", json={"stop_loss_price": 90.0})).status_code == 200
    assert await _pending(db_session, position_id) == (120.0, 90.0)


async def test_without_a_fresh_price_the_api_leaves_the_check_to_the_engine(api, db_session):
    c, position_id = api   # no live price for this coin

    assert (await c.post(f"/api/positions/{position_id}/take-profit", json={"take_profit_price": 99.0})).status_code == 200
    assert await _pending(db_session, position_id) == (99.0, None)
