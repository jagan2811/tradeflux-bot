"""
Batch 6 of the safety plan: live trading refuses to start without an alert
channel, and a crashed engine or monitor is reported by the other one's
heartbeat watcher (core/singleton_lock.watch_heartbeat) -- once when it goes
down, once when it's back, not on every check.
"""
import asyncio
from types import SimpleNamespace

import pytest
from sqlalchemy import text

import core.singleton_lock as singleton_lock
from core.alerting import require_alerts_in_live_mode
from core.exceptions import ConfigurationError

PEER = "zz_test_peer"


def test_live_mode_needs_an_alert_webhook():
    with pytest.raises(ConfigurationError, match="ALERT_WEBHOOK_URL"):
        require_alerts_in_live_mode(SimpleNamespace(TRADING_MODE="live", ALERT_WEBHOOK_URL="  "))
    require_alerts_in_live_mode(SimpleNamespace(TRADING_MODE="live", ALERT_WEBHOOK_URL="https://discord.com/api/webhooks/x"))
    require_alerts_in_live_mode(SimpleNamespace(TRADING_MODE="paper", ALERT_WEBHOOK_URL=""))


@pytest.fixture
async def watcher(db_session, monkeypatch):
    alerts = []

    async def capture(title, message, level="critical"):
        alerts.append(title)

    monkeypatch.setattr(singleton_lock, "send_alert", capture)
    monkeypatch.setattr(singleton_lock, "PEER_CHECK_INTERVAL_SECONDS", 0.05)
    monkeypatch.setattr(singleton_lock, "PEER_STALE_AFTER_SECONDS", 0.3)
    monkeypatch.setattr(singleton_lock, "PEER_MISSING_GRACE_SECONDS", 0.3)

    async def set_heartbeat(age_seconds):
        await db_session.execute(text("""
            INSERT INTO process_heartbeats (process_name, instance_id, started_at, updated_at, pid)
            VALUES (:p, 'peer', NOW(), NOW() - make_interval(secs => :age), 1)
            ON CONFLICT (process_name) DO UPDATE SET updated_at = EXCLUDED.updated_at
        """), {"p": PEER, "age": age_seconds})
        await db_session.commit()

    await db_session.execute(text("DELETE FROM process_heartbeats WHERE process_name = :p"), {"p": PEER})
    await db_session.commit()
    yield alerts, set_heartbeat
    await db_session.execute(text("DELETE FROM process_heartbeats WHERE process_name = :p"), {"p": PEER})
    await db_session.commit()


async def _wait_for(condition, timeout=3.0):
    for _ in range(int(timeout / 0.05)):
        if condition():
            return
        await asyncio.sleep(0.05)
    raise AssertionError("condition not met in time")


async def test_a_stopped_process_is_reported_once_and_its_recovery_too(watcher):
    alerts, set_heartbeat = watcher
    peer_alive = True

    async def peer():              # beats every 50 ms while "alive", like the real loop
        while peer_alive is not None:
            if peer_alive:
                await set_heartbeat(0)
            await asyncio.sleep(0.05)

    peer_task = asyncio.create_task(peer())
    running = True
    task = asyncio.create_task(singleton_lock.watch_heartbeat(PEER, lambda: running, consequence="Test consequence."))

    await asyncio.sleep(0.6)
    assert alerts == [], "a live heartbeat is not reported"

    peer_alive = False             # the peer crashes
    await _wait_for(lambda: alerts)
    await asyncio.sleep(0.3)
    assert alerts == [f"'{PEER}' is down"], "one alert per outage, not one per check"

    peer_alive = True              # it's back
    await _wait_for(lambda: len(alerts) == 2)
    assert alerts[1] == f"'{PEER}' is back up"

    running, peer_alive = False, None
    await asyncio.wait_for(task, timeout=2)
    await asyncio.wait_for(peer_task, timeout=2)


async def test_no_alert_during_the_startup_grace_period(watcher):
    alerts, _ = watcher            # no heartbeat row at all yet
    running = True
    task = asyncio.create_task(singleton_lock.watch_heartbeat(PEER, lambda: running, consequence=""))

    await asyncio.sleep(0.2)       # inside PEER_STALE_AFTER_SECONDS of starting
    assert alerts == []
    await _wait_for(lambda: alerts)  # after the grace period a missing peer is reported
    assert alerts == [f"'{PEER}' is down"]

    running = False
    await asyncio.wait_for(task, timeout=2)


async def test_a_restart_is_not_reported_but_a_heartbeat_missing_for_long_is(watcher, db_session):
    # A planned restart deletes the heartbeat row and the new process writes
    # one ~5 s later: that gap used to page "looks down (no heartbeat on record)".
    alerts, set_heartbeat = watcher
    state = {"beating": True, "stop": False}

    async def peer():              # beats every 50 ms while "beating", like the real loop
        while not state["stop"]:
            if state["beating"]:
                await set_heartbeat(0)
            await asyncio.sleep(0.05)

    async def drop_row():
        state["beating"] = False
        await asyncio.sleep(0.06)  # let a beat in flight land first
        await db_session.execute(text("DELETE FROM process_heartbeats WHERE process_name = :p"), {"p": PEER})
        await db_session.commit()

    peer_task = asyncio.create_task(peer())
    running = True
    task = asyncio.create_task(singleton_lock.watch_heartbeat(PEER, lambda: running, consequence=""))
    await asyncio.sleep(0.4)                                   # past the startup grace

    await drop_row()                                           # the restart...
    await asyncio.sleep(0.15)                                  # ...shorter than PEER_MISSING_GRACE_SECONDS
    state["beating"] = True
    await asyncio.sleep(0.3)
    assert alerts == [], "a restart-length gap is not an outage"

    await drop_row()                                           # gone for good
    await _wait_for(lambda: alerts)
    assert alerts == [f"'{PEER}' is down"]

    running, state["stop"] = False, True
    await asyncio.wait_for(task, timeout=2)
    await asyncio.wait_for(peer_task, timeout=2)
