"""
The Dashboard's P&L card over 1D / 1W / 1M / YTD / 1Y / ALL
(/api/dashboard/period-stats): equity now against the ledger's value at the
window's start, the same measure as the summary's 24h figure. The test DB is
shared, so these check how one known trade moves each window rather than
absolute totals.
"""
from datetime import timedelta

import httpx
import pytest
from sqlalchemy import text

from apps.api.api_server import app
from core.models.enums import PositionSide, PositionStatus
from core.time_utils import utcnow
from database.models.position import Position

SYM = "ZZPNLTESTUSDT"


async def _get(path):
    transport = httpx.ASGITransport(app=app, client=("127.0.0.1", 50000))
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
        res = await c.get(path)
    assert res.status_code == 200, res.text
    return res.json()


async def _pnl_by_period():
    return {p: (await _get(f"/api/dashboard/period-stats?period={p}"))["pnl"] for p in ("1D", "1W", "ALL")}


@pytest.fixture
async def clean(db_session):
    async def wipe():
        await db_session.execute(text("DELETE FROM positions WHERE symbol = :s"), {"s": SYM})
        await db_session.commit()

    await wipe()
    yield db_session
    await wipe()


async def test_a_trade_closed_three_days_ago_counts_in_1w_and_all_not_1d(clean):
    before = await _pnl_by_period()
    now = utcnow()
    clean.add(Position(bot_id=990301, strategy_id="PNL_TEST", symbol=SYM, side=PositionSide.LONG, size=1.0,
                       avg_entry_price=100.0, realized_pnl=50.0, commission_paid=0.0, status=PositionStatus.CLOSED,
                       opened_at=now - timedelta(days=4), closed_at=now - timedelta(days=3)))
    await clean.commit()

    after = await _pnl_by_period()
    assert after["1D"] == pytest.approx(before["1D"], abs=0.01)
    assert after["1W"] - before["1W"] == pytest.approx(50.0, abs=0.01)
    assert after["ALL"] - before["ALL"] == pytest.approx(50.0, abs=0.01)


async def test_1d_matches_the_summarys_24h_figure(clean):
    stats = await _get("/api/dashboard/period-stats?period=1D")
    summary = await _get("/api/portfolio/summary")
    assert stats["pnl"] == pytest.approx(summary["pnl_today"], abs=0.02)
    assert set(stats) >= {"pnl", "pnl_pct", "trades", "fees"}
