"""
The Goal Board's successful-trades tracker (/api/goal-board/trades): closed
trades netting at least $1 after fees, counted from the tracker's start, out
of 10,000 -- including trades a Reset Account moved to ledger_archive.
"""
import json
import time
from datetime import timedelta

import httpx
import pytest
from sqlalchemy import text

from apps.api.api_server import GOAL_TRADES_TARGET, app
from core.models.enums import PositionSide, PositionStatus
from core.time_utils import utcnow
from database.models.position import Position

SYM = "ZZGOALTESTUSDT"
KEY = "goal_trades_since"


async def _get():
    transport = httpx.ASGITransport(app=app, client=("127.0.0.1", 50000))
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
        res = await c.get("/api/goal-board/trades")
    assert res.status_code == 200, res.text
    return res.json()


@pytest.fixture
async def ledger(db_session):
    saved = (await db_session.execute(text("SELECT value FROM system_settings WHERE key = :k"), {"k": KEY})).scalar()

    async def wipe():
        await db_session.execute(text("DELETE FROM positions WHERE symbol = :s"), {"s": SYM})
        await db_session.execute(text("DELETE FROM ledger_archive WHERE row->>'symbol' = :s"), {"s": SYM})
        await db_session.commit()

    await wipe()
    yield db_session
    await wipe()
    await db_session.execute(text("DELETE FROM system_settings WHERE key = :k"), {"k": KEY})
    if saved is not None:
        await db_session.execute(text("INSERT INTO system_settings (key, value) VALUES (:k, :v)"), {"k": KEY, "v": saved})
    await db_session.commit()


async def _set_since(session, seconds_ago):
    """Starts the tracker `seconds_ago` before now (epoch seconds are UTC)."""
    await session.execute(text("""
        INSERT INTO system_settings (key, value) VALUES (:k, :v)
        ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value
    """), {"k": KEY, "v": time.time() - seconds_ago})
    await session.commit()


def _position(net, fee=0.1, closed_ago_min=10, status=PositionStatus.CLOSED):
    now = utcnow()
    return Position(bot_id=990401, strategy_id="GOAL_TEST", symbol=SYM, side=PositionSide.LONG, size=1.0,
                    avg_entry_price=100.0, realized_pnl=net + fee, commission_paid=fee, status=status,
                    opened_at=now - timedelta(minutes=closed_ago_min + 5),
                    closed_at=now - timedelta(minutes=closed_ago_min) if status == PositionStatus.CLOSED else None)


async def test_counts_trades_netting_a_dollar_after_fees_since_the_start(ledger):
    await _set_since(ledger, 3600)
    baseline = await _get()
    ledger.add_all([
        _position(1.00),                                       # exactly $1 net: counts
        _position(2.50),                                       # counts
        _position(0.99),                                       # just under: doesn't
        _position(1.20, fee=0.5),                              # $1.70 gross - $0.50 fee = $1.20 net: counts
        _position(5.0, closed_ago_min=120),                    # before the start: doesn't
        _position(3.0, status=PositionStatus.OPEN),            # still open: doesn't
    ])
    await ledger.commit()
    after = await _get()
    assert after["count"] - baseline["count"] == 3
    assert after["target"] == GOAL_TRADES_TARGET == 10_000 and after["min_profit"] == 1.0


async def test_archived_trades_still_count(ledger):
    await _set_since(ledger, 3600)
    baseline = (await _get())["count"]
    row = {"symbol": SYM, "status": "CLOSED", "realized_pnl": 4.0, "commission_paid": 0.2,
           "closed_at": (utcnow() - timedelta(minutes=5)).isoformat()}
    await ledger.execute(text("""
        INSERT INTO ledger_archive (archived_at, source_table, row) VALUES (:t, 'positions', CAST(:row AS JSONB))
    """), {"t": utcnow(), "row": json.dumps(row)})
    await ledger.commit()
    assert (await _get())["count"] == baseline + 1


async def test_the_tracker_starts_counting_from_its_first_read(ledger):
    await ledger.execute(text("DELETE FROM system_settings WHERE key = :k"), {"k": KEY})
    await ledger.commit()
    ledger.add(_position(9.0, closed_ago_min=30))              # before the tracker existed
    await ledger.commit()
    first = await _get()
    assert first["count"] == 0
    stored = (await ledger.execute(text("SELECT value FROM system_settings WHERE key = :k"), {"k": KEY})).scalar()
    assert abs(stored - time.time()) < 60
