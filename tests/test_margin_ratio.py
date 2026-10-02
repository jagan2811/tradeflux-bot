"""
The margin-ratio watch: with cross margin Binance liquidates when maintenance
margin reaches the margin balance (100%), and nothing watched it. The monitor
now alerts at 50% and 80% and the dashboard lists it.
"""
import time

import httpx
import pytest
from sqlalchemy import text

import apps.worker.monitor_loop as monitor_loop
from apps.worker.monitor_loop import SystemMonitor
from risk.margin import margin_level, margin_ratio


def _asset(name, maint, balance):
    return {"asset": name, "maintMargin": str(maint), "marginBalance": str(balance)}


# --- The rule ---------------------------------------------------------------------------------

def test_each_margin_asset_stands_alone_and_the_worst_counts():
    account = {"totalMaintMargin": "10", "totalMarginBalance": "1000",   # USDT only, in this mode
               "assets": [_asset("USDT", 10, 100), _asset("USDC", 60, 100), _asset("BNB", 0, 5)]}
    assert margin_ratio(account, multi_assets=False) == (pytest.approx(0.6), "USDC")


def test_an_asset_with_margin_used_but_no_balance_is_as_bad_as_it_gets():
    assert margin_ratio({"assets": [_asset("USDC", 5, 0)]}, multi_assets=False)[0] == float("inf")


def test_in_multi_assets_mode_the_account_totals_count():
    account = {"totalMaintMargin": "30", "totalMarginBalance": "100", "assets": [_asset("USDC", 60, 100)]}
    assert margin_ratio(account, multi_assets=True) == (pytest.approx(0.3), "account")


def test_no_positions_means_no_ratio():
    assert margin_ratio({"assets": [_asset("USDT", 0, 100)]}, multi_assets=False) == (0.0, None)


@pytest.mark.parametrize("ratio, level", [(0.49, None), (0.5, "warn"), (0.79, "warn"), (0.8, "critical")])
def test_the_alert_levels(ratio, level):
    assert margin_level(ratio) == level


# --- The monitor ------------------------------------------------------------------------------

class _Binance:
    def __init__(self):
        self.ratio = 0.0

    async def get_multi_assets_mode(self):
        return False

    async def get_account(self):
        return {"assets": [_asset("USDT", self.ratio * 1000, 1000)]}


@pytest.fixture
async def saved_margin(db_session):
    keys = ["margin_ratio", "margin_ratio_at"]
    before = dict((await db_session.execute(text(
        "SELECT key, value FROM system_settings WHERE key = ANY(:k)"), {"k": keys})).fetchall())

    async def put(ratio, at):
        for key, value in (("margin_ratio", ratio), ("margin_ratio_at", at)):
            await db_session.execute(text("""INSERT INTO system_settings (key, value) VALUES (:k, :v)
                ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value"""), {"k": key, "v": value})
        await db_session.commit()

    yield put
    await db_session.execute(text("DELETE FROM system_settings WHERE key = ANY(:k)"), {"k": keys})
    for key, value in before.items():
        await db_session.execute(text("INSERT INTO system_settings (key, value) VALUES (:k, :v)"), {"k": key, "v": value})
    await db_session.commit()


async def test_the_monitor_alerts_as_the_ratio_rises_and_says_when_it_falls(db_session, saved_margin, monkeypatch):
    alerts = []

    async def capture(title, message, level="critical"):
        alerts.append(title)

    monkeypatch.setattr(monitor_loop, "send_alert", capture)
    monitor, binance = SystemMonitor(), _Binance()
    monitor._rest_client = binance

    for ratio in (0.3, 0.6, 0.6, 0.85, 0.2):
        binance.ratio = ratio
        await monitor._check_margin_ratio()
    assert alerts == ["Margin ratio high", "Margin ratio critical", "Margin ratio back to normal"]
    stored = (await db_session.execute(text("SELECT value FROM system_settings WHERE key = 'margin_ratio'"))).scalar()
    assert stored == pytest.approx(0.2)


async def test_the_monitor_reminds_while_the_ratio_stays_high(saved_margin, monkeypatch):
    alerts = []

    async def capture(title, message, level="critical"):
        alerts.append(title)

    monkeypatch.setattr(monitor_loop, "send_alert", capture)
    monitor, binance = SystemMonitor(), _Binance()
    monitor._rest_client, binance.ratio = binance, 0.6
    await monitor._check_margin_ratio()
    monitor._margin_alerted_at -= monitor.MARGIN_REMIND_SECONDS
    await monitor._check_margin_ratio()
    assert alerts == ["Margin ratio high", "Margin ratio high"]


# --- The dashboard ----------------------------------------------------------------------------

async def test_health_lists_a_fresh_high_ratio_only(saved_margin):
    from apps.api.api_server import app
    transport = httpx.ASGITransport(app=app, client=("127.0.0.1", 50000))

    async def margin_problems():
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            return [p for p in (await client.get("/api/health")).json()["problems"] if p["key"] == "margin_ratio"]

    await saved_margin(0.7, time.time())
    [problem] = await margin_problems()
    assert problem["text"].startswith("Margin ratio is 70%")
    await saved_margin(0.7, time.time() - 600)          # a reading the monitor no longer refreshes
    assert await margin_problems() == []
