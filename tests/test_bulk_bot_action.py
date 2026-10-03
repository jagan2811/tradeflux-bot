"""
Bot Center's Run all / Pause all (POST /api/bots/bulk-action): one request
sets every bot's bot_status row, which the trading engine polls.
"""
import httpx
import pytest
from sqlalchemy import text

import apps.api.api_server as api_server
from apps.api.api_server import app
from core.config.settings import settings

RUNNING, PAUSED, STOPPED, NO_ROW = 990101, 990102, 990103, 990104
OURS = [RUNNING, PAUSED, STOPPED, NO_ROW]


@pytest.fixture
async def bots(db_session):
    # The action touches every bot, so the others' statuses are put back after.
    before = (await db_session.execute(text("SELECT bot_id, status, updated_at FROM bot_status"))).fetchall()

    async def clean():
        await db_session.execute(text("DELETE FROM bot_status WHERE bot_id = ANY(:ids)"), {"ids": OURS})
        await db_session.execute(text("DELETE FROM bots WHERE id = ANY(:ids)"), {"ids": OURS})
        await db_session.commit()

    await clean()
    for bot_id in OURS:
        await db_session.execute(text("""
            INSERT INTO bots (id, name, symbol, strategy_id, icon_str, badge_color, strategy_params, created_at)
            VALUES (:id, :name, :symbol, 'GOAL_HUNTER_V1', 'Z', 'slate', '{}', NOW())
        """), {"id": bot_id, "name": f"Bulk test {bot_id}", "symbol": f"ZZBULK{bot_id}USDT"})
    for bot_id, status in ((RUNNING, "Running"), (PAUSED, "Paused"), (STOPPED, "Stopped")):
        await db_session.execute(text("INSERT INTO bot_status (bot_id, status, updated_at) VALUES (:id, :s, NOW())"),
                                 {"id": bot_id, "s": status})
    await db_session.commit()
    yield db_session
    await clean()
    await db_session.execute(text("DELETE FROM bot_status"))
    for bot_id, status, updated_at in before:
        await db_session.execute(text("INSERT INTO bot_status (bot_id, status, updated_at) VALUES (:id, :s, :u)"),
                                 {"id": bot_id, "s": status, "u": updated_at})
    await db_session.commit()


async def _post(monkeypatch, action, kill_switch=False):
    monkeypatch.setattr(settings, "INTERNAL_API_KEY", "test-key")

    async def kill_switch_is_active():
        return kill_switch

    monkeypatch.setattr(api_server, "kill_switch_is_active", kill_switch_is_active)
    transport = httpx.ASGITransport(app=app, client=("127.0.0.1", 50000))
    async with httpx.AsyncClient(transport=transport, base_url="http://test", headers={"X-API-Key": "test-key"}) as c:
        return await c.post("/api/bots/bulk-action", json={"action": action})


async def _statuses(session):
    session.expire_all()
    rows = (await session.execute(text("SELECT bot_id, status FROM bot_status WHERE bot_id = ANY(:ids)"),
                                  {"ids": OURS})).fetchall()
    return dict(rows)


async def test_pause_all_pauses_running_bots_and_leaves_stopped_ones(bots, monkeypatch):
    res = await _post(monkeypatch, "pause")
    assert res.status_code == 200 and res.json()["new_state"] == "Paused"
    assert {RUNNING, NO_ROW} <= set(res.json()["bot_ids"]) and PAUSED not in res.json()["bot_ids"]
    # A bot with no row is shown as Running, so it's paused too.
    assert await _statuses(bots) == {RUNNING: "Paused", PAUSED: "Paused", STOPPED: "Stopped", NO_ROW: "Paused"}


async def test_run_all_starts_paused_and_stopped_bots(bots, monkeypatch):
    res = await _post(monkeypatch, "start")
    assert res.status_code == 200
    assert {PAUSED, STOPPED, NO_ROW} <= set(res.json()["bot_ids"]) and RUNNING not in res.json()["bot_ids"]
    assert set((await _statuses(bots)).values()) == {"Running"}


async def test_run_all_is_refused_while_entries_are_stopped(bots, monkeypatch):
    res = await _post(monkeypatch, "start", kill_switch=True)
    assert res.status_code == 403 and "Resume trading" in res.json()["detail"]
    assert (await _statuses(bots))[PAUSED] == "Paused"


async def test_only_start_and_pause_are_accepted(bots, monkeypatch):
    assert (await _post(monkeypatch, "stop")).status_code == 400


async def test_it_needs_the_api_key(bots, monkeypatch):
    monkeypatch.setattr(settings, "INTERNAL_API_KEY", "test-key")
    transport = httpx.ASGITransport(app=app, client=("127.0.0.1", 50000))
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
        res = await c.post("/api/bots/bulk-action", json={"action": "pause"})
    assert res.status_code in (401, 403)
    assert (await _statuses(bots))[RUNNING] == "Running"
