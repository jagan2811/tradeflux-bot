"""
Ledger equity must charge each fee exactly once. An exit fill's fee is
already netted into the realized_pnl OrderManager books onto the position,
so get_current_equity may only subtract the other (entry) fees on top.

Runs against the shared live Postgres (see tests/conftest.py), so it
asserts DELTAS with amounts large enough that concurrent live trading
can't blur the result.
"""
import pytest
from sqlalchemy import text

from core.models.enums import PositionSide, PositionStatus
from core.time_utils import utcnow
from database.repository import TradingRepository

TEST_BOT_ID = 999


async def _insert_order(session, client_order_id, commission, position_id):
    await session.execute(text("""
        INSERT INTO order_executions (client_order_id, symbol, side, order_type, status, price, quantity,
                                      filled_quantity, avg_fill_price, bot_id, strategy_id, commission_paid,
                                      commission_asset, position_id, created_at, updated_at)
        VALUES (:cid, 'NXSTESTUSDT', 'BUY', 'MARKET', 'FILLED', 100, 1, 1, 100, :bot, 'TEST_STRAT', :fee,
                'USDT', :pid, NOW(), NOW())
    """), {"cid": client_order_id, "fee": commission, "pid": position_id, "bot": TEST_BOT_ID})


async def test_exit_fees_are_not_charged_twice(db_session):
    repo = TradingRepository(db_session)
    equity_before = await repo.get_current_equity(1000.0)
    entry_fees_before = await repo.get_entry_commission()

    # A closed trade: +1100 gross, the 100 exit fee already netted into
    # realized_pnl (as _handle_exit_fill books it), 50 paid on entry.
    position = await repo.create_position({
        "bot_id": TEST_BOT_ID, "strategy_id": "TEST_STRAT", "symbol": "NXSTESTUSDT",
        "side": PositionSide.LONG, "size": 1.0, "avg_entry_price": 100.0,
        "realized_pnl": 1000.0, "commission_paid": 50.0, "status": PositionStatus.CLOSED,
        "opened_at": utcnow(), "closed_at": utcnow(),
    })
    await _insert_order(db_session, "NXS_equitytest_entry", 50.0, position.id)
    await _insert_order(db_session, f"NXS_EXIT_{position.id}_TP", 100.0, position.id)
    await db_session.commit()

    assert await repo.get_entry_commission() - entry_fees_before == pytest.approx(50.0, abs=1.0)
    # 1000 net-of-exit-fee realized minus the 50 entry fee. Subtracting
    # every order's fee (the old behaviour) would give 850.
    assert await repo.get_current_equity(1000.0) - equity_before == pytest.approx(950.0, abs=20.0)
