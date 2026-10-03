"""
A closed position's trade size is what its entry bought, not positions.size
(analytics/trade_size.py). A take-profit that fills in pieces shrinks size,
and the last piece closes the position without touching it -- live on
3 Oct 2026, 3,865 WLFI bought, size 7, and a +2,244% average return on
three ~+0.6% take-profits in Trading Analytics.
"""
from datetime import timedelta

import httpx
import pytest
from sqlalchemy import text

from apps.api.api_server import app
from core.models.enums import PositionSide, PositionStatus
from core.time_utils import utcnow
from database.models.position import Position

SYM = "ZZSIZETESTUSDT"
BOT = 990201


@pytest.fixture
async def ledger(db_session):
    async def clean():
        await db_session.execute(text("DELETE FROM order_executions WHERE symbol = :s"), {"s": SYM})
        await db_session.execute(text("DELETE FROM positions WHERE symbol = :s"), {"s": SYM})
        await db_session.execute(text("DELETE FROM bot_configs WHERE bot_id = :b"), {"b": BOT})
        await db_session.commit()

    await clean()
    now = utcnow()
    await db_session.execute(text("""
        INSERT INTO bot_configs (bot_id, investment_amount, stop_loss_pct, take_profit_pct, leverage, stop_loss_enabled)
        VALUES (:b, 100, 0.5, 1.0, 20, FALSE)
    """), {"b": BOT})

    async def position(size_left, bought, pnl, status=PositionStatus.CLOSED):
        # Bought `bought` at 0.056; size_left is what positions.size ended at.
        p = Position(bot_id=BOT, strategy_id="SIZE_TEST", symbol=SYM, side=PositionSide.LONG, size=size_left,
                     avg_entry_price=0.056, realized_pnl=pnl, commission_paid=0.0, status=status,
                     opened_at=now - timedelta(minutes=60),
                     closed_at=now - timedelta(minutes=30) if status == PositionStatus.CLOSED else None)
        db_session.add(p)
        await db_session.flush()
        await db_session.execute(text("""
            INSERT INTO order_executions (client_order_id, bot_id, strategy_id, symbol, side, order_type, status,
                                          price, quantity, filled_quantity, position_id, leg, created_at, updated_at)
            VALUES (:cid, :b, 'SIZE_TEST', :s, 'BUY', 'MARKET', 'FILLED', 0.056, :q, :q, :pid, 'ENTRY', :now, :now)
        """), {"cid": f"NXS_SIZETEST_{p.id}", "b": BOT, "s": SYM, "q": bought, "pid": p.id, "now": now})
        return p.id

    one_piece = await position(size_left=4000.0, bought=4000.0, pnl=1.12)     # TP filled at once
    in_pieces = await position(size_left=7.0, bought=4000.0, pnl=1.12)        # TP filled in pieces: size = last piece
    still_open = await position(size_left=4000.0, bought=4000.0, pnl=0.0, status=PositionStatus.OPEN)
    await db_session.commit()
    yield {"one_piece": one_piece, "in_pieces": in_pieces, "still_open": still_open}
    await clean()


async def _get(path):
    transport = httpx.ASGITransport(app=app, client=("127.0.0.1", 50000))
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
        res = await c.get(path)
    assert res.status_code == 200, res.text
    return res.json()


async def test_trading_analytics_returns_use_what_was_bought(ledger):
    data = await _get("/api/analytics")
    [pair] = [p for p in data["pair_performance"]["pairs"] if p["symbol"] == SYM]
    # +1.12 on 4,000 x 0.056 / 20 = 11.2 margin -> +10% each, not +10% and +5,714%.
    assert pair["trades"] == 2 and pair["avg_return_pct"] == pytest.approx(10.0)


async def test_the_shared_size_is_entry_fills_when_closed_and_open_size_when_open(ledger, db_session):
    from analytics.trade_size import ENTRY_QTY_JOIN, TRADE_SIZE
    rows = dict((await db_session.execute(text(
        f"SELECT p.id, {TRADE_SIZE} FROM positions p {ENTRY_QTY_JOIN} WHERE p.symbol = :s"), {"s": SYM})).fetchall())
    assert rows[ledger["in_pieces"]] == pytest.approx(4000.0)      # not 7
    assert rows[ledger["one_piece"]] == pytest.approx(4000.0)
    assert rows[ledger["still_open"]] == pytest.approx(4000.0)
