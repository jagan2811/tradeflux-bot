"""
Batch 17 of the Phase 4 plan: a strategy scorecard that counts open
positions at today's price, and a ledger that matches Binance's wallet --
including the fee of an exit that filled while the engine was down.
"""
import asyncio
from datetime import datetime, timedelta

import pytest
from sqlalchemy import text

from core.models.enums import OrderSide, OrderStatus, OrderType, PositionStatus
from core.models.events import SignalEvent
from core.time_utils import utcnow
from database.repository import TradingRepository
from tests.test_order_manager_integration import _drain, om  # noqa: F401  (om is a fixture)


# --- Fee of a fill settled by reconciliation ------------------------------------------

async def test_an_exit_settled_by_reconciliation_books_its_fee(om, db_session):
    broker = om.broker
    await om.submit_entry(SignalEvent(
        strategy_id="TEST_STRAT", bot_id=999, symbol="BTCUSDT",
        side=OrderSide.BUY, order_type=OrderType.MARKET,
        suggested_quantity=1.0, suggested_price=100.0,
    ))
    await _drain(broker)
    await asyncio.sleep(0.1)
    snap = om.position_store.get(999, "BTCUSDT")
    tp_id = f"NXS_EXIT_{snap.id}_TP"

    await db_session.execute(text("UPDATE order_executions SET created_at = :t WHERE client_order_id = :cid"),
                             {"t": utcnow() - timedelta(seconds=999), "cid": tp_id})
    await db_session.commit()

    real_get_order = broker.get_order

    async def get_order(symbol, client_order_id):
        # The take-profit filled while the engine wasn't listening; the
        # order's status says so but carries no fee.
        if client_order_id == tp_id:
            return {"orderId": "777", "clientOrderId": tp_id, "status": "FILLED",
                    "executedQty": str(snap.size), "avgPrice": str(snap.take_profit_price)}
        return await real_get_order(symbol, client_order_id)

    async def get_order_trades(symbol, order_id):
        assert order_id == "777"
        return [{"orderId": 777, "qty": str(snap.size / 2), "price": str(snap.take_profit_price), "commission": "0.02"},
                {"orderId": 777, "qty": str(snap.size / 2), "price": str(snap.take_profit_price), "commission": "0.03"}]

    broker.get_order = get_order
    broker.get_order_trades = get_order_trades
    await om.resolve_stale_orders()

    db_session.expire_all()
    order = await TradingRepository(db_session).get_order_by_client_id(tp_id)
    assert order.status == OrderStatus.FILLED
    assert order.commission_paid == pytest.approx(0.05)
    row = (await db_session.execute(text("SELECT status, realized_pnl FROM positions WHERE id = :id"), {"id": snap.id})).fetchone()
    assert row.status == PositionStatus.CLOSED.value
    gross = (snap.take_profit_price - snap.avg_entry_price) * snap.size
    assert row.realized_pnl == pytest.approx(gross - 0.05, abs=0.01)


async def test_a_failed_fee_lookup_still_settles_the_fill(om, db_session):
    order = type("Order", (), {"exchange_order_id": "5", "commission_paid": 0.0})()

    async def broken(symbol, order_id):
        raise ConnectionError("down")

    om.broker.get_order_trades = broken
    from core.models.events import ExecutionReportEvent
    event = ExecutionReportEvent(order_id="5", client_order_id="X", symbol="BTCUSDT", side=OrderSide.SELL,
                                 status=OrderStatus.FILLED, filled_quantity=1.0, average_price=110.0)
    assert await om._with_trade_fees(event, order) == event


# --- Scorecard math -------------------------------------------------------------------

from analytics.strategy_scorecard import compare_with_binance, compute_scorecard  # noqa: E402

NOW = datetime(2026, 9, 30, 12, 0)


def _pos(status, realized=0.0, fee=0.1, mark=None, side="LONG", entry=100.0, size=1.0, adverse=None,
         opened=NOW - timedelta(hours=2), closed=None, symbol="AAAUSDT", strategy="GOAL_HUNTER_V1"):
    return {"strategy_id": strategy, "symbol": symbol, "side": side, "size": size, "entry": entry, "leverage": 20.0,
            "status": status, "realized_pnl": realized, "commission_paid": fee, "opened_at": opened,
            "closed_at": closed if closed or status == "OPEN" else NOW - timedelta(hours=1),
            "mark": mark, "adverse_pct": adverse}


def test_open_positions_count_at_the_mark_and_funding_is_added():
    card = compute_scorecard([
        _pos("CLOSED", realized=1.0, adverse=-0.5),                     # +0.9 net
        _pos("CLOSED", realized=1.0, adverse=-1.5, symbol="BBBUSDT"),   # +0.9 net
        _pos("OPEN", mark=95.0, adverse=-6.0, symbol="CCCUSDT"),        # -5.1 at the mark
        _pos("OPEN", mark=90.0, side="SHORT", symbol="DDDUSDT"),        # +9.9 at the mark
    ], {"AAAUSDT": -0.2}, NOW)
    t = card["total"]
    assert t["closed_net"] == pytest.approx(1.8)
    assert t["open_net"] == pytest.approx(4.8)
    assert t["net_total"] == pytest.approx(1.8 + 4.8 - 0.2)
    assert t["closed_win_rate"] == 100.0 and t["win_rate_now"] == 75.0
    assert t["expectancy"] == pytest.approx(6.6 / 4)
    assert t["expectancy_ci"][0] < t["expectancy"] < t["expectancy_ci"][1]
    assert [b["closed"] for b in t["adverse"]["bands"]] == [1, 1, 0, 0, 0]
    assert [b["open"] for b in t["adverse"]["bands"]] == [0, 0, 0, 0, 1]
    assert t["adverse"]["worst_open_pct"] == 6.0 and t["adverse"]["worst_closed_pct"] == 1.5
    assert t["margin_in_losers"] == pytest.approx(5.0)                  # 1 x 100 / 20
    assert card["strategies"][0]["funding"] == pytest.approx(-0.2)


def test_strategies_are_scored_separately_and_unpriced_positions_are_flagged():
    card = compute_scorecard([
        _pos("CLOSED", realized=2.0, strategy="A"),
        _pos("OPEN", mark=None, strategy="B", symbol="BBBUSDT", opened=NOW - timedelta(hours=30)),
    ], {}, NOW)
    by_id = {s["strategy_id"]: s for s in card["strategies"]}
    assert by_id["A"]["net_total"] == pytest.approx(1.9)
    assert by_id["B"]["open_unpriced"] == 1 and by_id["B"]["trades_counted"] == 0
    assert by_id["B"]["open_over_24h"] == 1


def test_the_binance_comparison_flags_a_gap_over_fifty_cents():
    same = {"wallet": 143.51, "funding": -1.78, "unrealized": -149.0}
    assert compare_with_binance({**same, "wallet": 143.60}, same)["matches"] is True
    off = compare_with_binance({**same, "wallet": 151.15}, same)
    assert off["matches"] is False and off["wallet_gap"] == pytest.approx(7.64)


# --- Endpoint -------------------------------------------------------------------------

async def test_the_scorecard_endpoint_reads_positions_candles_and_funding(db_session):
    import httpx
    from apps.api.api_server import app

    symbol = "ZZSCOREUSDT"
    opened = utcnow() - timedelta(minutes=30)
    await db_session.execute(text("DELETE FROM positions WHERE symbol = :s"), {"s": symbol})
    await db_session.execute(text("DELETE FROM candlesticks WHERE symbol = :s"), {"s": symbol})
    await db_session.execute(text("""
        INSERT INTO positions (bot_id, strategy_id, symbol, side, size, avg_entry_price, realized_pnl, commission_paid,
                               status, opened_at, updated_at)
        VALUES (0, 'ZZ_SCORE', :s, 'LONG', 2, 50, 0, 0.04, 'OPEN', :o, :o)
    """), {"s": symbol, "o": opened})
    await db_session.execute(text("""
        INSERT INTO live_prices (symbol, price, updated_at) VALUES (:s, 49, NOW())
        ON CONFLICT (symbol) DO UPDATE SET price = 49
    """), {"s": symbol})
    await db_session.execute(text("""
        INSERT INTO candlesticks (symbol, timestamp, interval, open, high, low, close, volume, is_closed)
        VALUES (:s, :t, '1m', 50, 50.5, 48.5, 49, 1, true)
    """), {"s": symbol, "t": opened + timedelta(minutes=5)})
    await db_session.commit()
    try:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            body = (await client.get("/api/strategy-scorecard")).json()
        mine = next(s for s in body["strategies"] if s["strategy_id"] == "ZZ_SCORE")
        assert mine["open_net"] == pytest.approx(-2.04)                  # (49 - 50) x 2, minus the entry fee
        assert mine["adverse"]["worst_open_pct"] == pytest.approx(3.0)   # low 48.5 vs entry 50
    finally:
        await db_session.execute(text("DELETE FROM positions WHERE symbol = :s"), {"s": symbol})
        await db_session.execute(text("DELETE FROM candlesticks WHERE symbol = :s"), {"s": symbol})
        await db_session.execute(text("DELETE FROM live_prices WHERE symbol = :s"), {"s": symbol})
        await db_session.commit()


async def test_the_binance_check_is_off_in_paper_mode(db_session):
    import httpx
    from apps.api.api_server import app

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        body = (await client.get("/api/strategy-scorecard/binance-check")).json()
    assert body["available"] is False
