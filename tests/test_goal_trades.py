"""
The Goal Board's successful-trades tracker (/api/goal-board/trades): closed
trades in profit after fees, counted from the tracker's start or
the last Reset Account (whichever is later), out of 150,000.
"""
import time
from datetime import timedelta

import httpx
import pytest
from sqlalchemy import text

from apps.api.api_server import GOAL_TRADES_TARGET, app
from core.models.enums import PositionSide, PositionStatus
from core.time_utils import utcfromtimestamp, utcnow
from database.models.position import Position

SYM = "ZZGOALTESTUSDT"
KEY = "goal_trades_since"
RESET_KEY = "ledger_reset_at"


async def _get():
    transport = httpx.ASGITransport(app=app, client=("127.0.0.1", 50000))
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
        res = await c.get("/api/goal-board/trades")
    assert res.status_code == 200, res.text
    return res.json()


@pytest.fixture
async def ledger(db_session):
    saved = {k: (await db_session.execute(text("SELECT value FROM system_settings WHERE key = :k"), {"k": k})).scalar()
             for k in (KEY, RESET_KEY)}
    # No reset unless a test makes one: a real one would move the count's start.
    await db_session.execute(text("DELETE FROM system_settings WHERE key = :k"), {"k": RESET_KEY})

    async def wipe():
        await db_session.execute(text("DELETE FROM positions WHERE symbol = :s"), {"s": SYM})
        await db_session.execute(text("DELETE FROM ledger_archive WHERE row->>'symbol' = :s"), {"s": SYM})
        await db_session.commit()

    await wipe()
    yield db_session
    await wipe()
    for k, v in saved.items():
        await db_session.execute(text("DELETE FROM system_settings WHERE key = :k"), {"k": k})
        if v is not None:
            await db_session.execute(text("INSERT INTO system_settings (key, value) VALUES (:k, :v)"), {"k": k, "v": v})
    await db_session.commit()


async def _set_since(session, seconds_ago, key=KEY):
    """Starts the tracker (or records a Reset Account) `seconds_ago` before now
    (epoch seconds are UTC)."""
    await session.execute(text("""
        INSERT INTO system_settings (key, value) VALUES (:k, :v)
        ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value
    """), {"k": key, "v": time.time() - seconds_ago})
    await session.commit()


def _position(net, fee=0.1, closed_ago_min=10, status=PositionStatus.CLOSED):
    now = utcnow()
    return Position(bot_id=990401, strategy_id="GOAL_TEST", symbol=SYM, side=PositionSide.LONG, size=1.0,
                    avg_entry_price=100.0, realized_pnl=net + fee, commission_paid=fee, status=status,
                    opened_at=now - timedelta(minutes=closed_ago_min + 5),
                    closed_at=now - timedelta(minutes=closed_ago_min) if status == PositionStatus.CLOSED else None)


async def test_counts_profitable_trades_after_fees_since_the_start(ledger):
    await _set_since(ledger, 3600)
    baseline = await _get()
    ledger.add_all([
        _position(0.01),                                       # any profit counts
        _position(2.50),                                       # counts
        _position(0.0),                                        # only covers its fee: doesn't
        _position(-0.05, fee=0.1),                             # $0.05 gross, a loss after fees: doesn't
        _position(1.20, fee=0.5),                              # $1.70 gross - $0.50 fee = $1.20 net: counts
        _position(5.0, closed_ago_min=120),                    # before the start: doesn't
        _position(3.0, status=PositionStatus.OPEN),            # still open: doesn't
    ])
    await ledger.commit()
    after = await _get()
    assert after["count"] - baseline["count"] == 3
    assert after["target"] == GOAL_TRADES_TARGET == 150_000


async def test_a_reset_account_starts_the_count_over(ledger):
    await _set_since(ledger, 3600)
    ledger.add_all([_position(4.0, closed_ago_min=30), _position(2.0, closed_ago_min=5)])
    await ledger.commit()
    before = await _get()
    await _set_since(ledger, 15 * 60, key=RESET_KEY)            # reset 15 min ago
    after = await _get()
    assert after["count"] == before["count"] - 1                # the trade from before the reset drops out
    assert after["since"].startswith(utcfromtimestamp(time.time() - 15 * 60).isoformat()[:16])


async def test_an_older_reset_doesnt_move_a_later_start(ledger):
    await _set_since(ledger, 3600)
    await _set_since(ledger, 7200, key=RESET_KEY)
    assert (await _get())["since"].startswith(utcfromtimestamp(time.time() - 3600).isoformat()[:16])


async def test_the_tracker_starts_counting_from_its_first_read(ledger):
    await ledger.execute(text("DELETE FROM system_settings WHERE key = :k"), {"k": KEY})
    await ledger.commit()
    ledger.add(_position(9.0, closed_ago_min=30))              # before the tracker existed
    await ledger.commit()
    first = await _get()
    assert first["count"] == 0
    stored = (await ledger.execute(text("SELECT value FROM system_settings WHERE key = :k"), {"k": KEY})).scalar()
    assert abs(stored - time.time()) < 60
