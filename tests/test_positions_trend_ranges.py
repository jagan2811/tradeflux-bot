"""
The Positions trend chart's ranges: 24h and 7 days as before, plus 1 month,
year to date, 1 year and all time, each sized to at most ~120 points.
"""
from datetime import datetime, timedelta

import httpx
import pytest

from analytics.positions_trend import TREND_MAX_POINTS, TREND_RANGES, bucket_ends, trend_window

NOW = datetime(2026, 10, 19, 13, 20)


def _points(key, first=None):
    since, step = trend_window(key, NOW, first)
    return since, step, len(bucket_ends(since, NOW, step))


def test_24h_and_7d_keep_their_buckets():
    assert trend_window("24H", NOW) == (NOW - timedelta(hours=24), 900)
    assert trend_window("7D", NOW) == (NOW - timedelta(days=7), 7200)


@pytest.mark.parametrize("key, since, step", [
    ("1M", NOW - timedelta(days=30), 21600),          # 6 h -> 120 points
    ("YTD", datetime(2026, 1, 1), 259200),            # 3 days from 1 January
    ("1Y", NOW - timedelta(days=365), 345600),        # 4 days
])
def test_the_longer_ranges(key, since, step):
    got_since, got_step, n = _points(key)
    assert (got_since, got_step) == (since, step)
    assert n <= TREND_MAX_POINTS + 1                  # +1: the final "now" point


def test_all_time_starts_at_the_first_position():
    first = datetime(2025, 3, 2, 8, 0)
    since, step, n = _points("ALL", first)
    assert since == first and n <= TREND_MAX_POINTS + 1
    # No positions yet, or only recent ones: the last 24 hours.
    assert _points("ALL", None)[0] == NOW - timedelta(hours=24)
    assert _points("ALL", NOW - timedelta(hours=2))[0] == NOW - timedelta(hours=24)


def test_year_to_date_early_in_january_still_has_points():
    since, step = trend_window("YTD", datetime(2027, 1, 1, 3, 0))
    assert since == datetime(2027, 1, 1) and step == 900


def test_an_unknown_range_falls_back_to_24h():
    assert trend_window("5Y", NOW) == trend_window("24H", NOW)


@pytest.mark.parametrize("key", TREND_RANGES)
async def test_every_range_is_served(db_session, key):
    from apps.api.api_server import app
    transport = httpx.ASGITransport(app=app, client=("127.0.0.1", 50000))
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
        body = (await c.get(f"/api/positions/trend?range={key.lower()}")).json()
    assert body["range"] == key and body["since"].endswith("Z")
    assert 1 <= len(body["points"]) <= TREND_MAX_POINTS + 1


async def test_all_time_counts_the_very_first_position(db_session):
    """ALL starts exactly at the first position's opened_at; it counted
    only positions opened after the start, so it showed one fewer than 1M."""
    from apps.api.api_server import app
    transport = httpx.ASGITransport(app=app, client=("127.0.0.1", 50000))
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
        everything = (await c.get("/api/positions/trend?range=ALL")).json()
    from sqlalchemy import text
    total = (await db_session.execute(text("SELECT COUNT(*) FROM positions WHERE opened_at IS NOT NULL"))).scalar()
    assert everything["opened_in_range"] == total
