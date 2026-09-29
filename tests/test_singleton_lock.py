"""
The engine lock's heartbeat (core/singleton_lock.py) against the test
database: losing the lock to another instance must hand control to on_lost
(the engine stops and exits instead of trading alongside the new owner), and
a heartbeat that can't be renewed must report a lapse, then its recovery.
"""
import asyncio
from types import SimpleNamespace

import pytest
from sqlalchemy import text

import core.singleton_lock as singleton_lock
from apps.worker.trading_engine import TradingEngine
from tests.test_order_manager_integration import _entry, om  # noqa: F401  (om is a fixture)

PROC = "zz_test_process"


@pytest.fixture
async def fast_heartbeat(db_session, monkeypatch):
    monkeypatch.setattr(singleton_lock, "HEARTBEAT_INTERVAL_SECONDS", 0.05)
    monkeypatch.setattr(singleton_lock, "LAPSE_AFTER_SECONDS", 0.2)
    monkeypatch.setattr(singleton_lock, "send_alert", _no_alert)
    await db_session.execute(text("DELETE FROM process_heartbeats WHERE process_name = :p"), {"p": PROC})
    await db_session.commit()
    yield db_session
    await db_session.execute(text("DELETE FROM process_heartbeats WHERE process_name = :p"), {"p": PROC})
    await db_session.commit()


async def _no_alert(*args, **kwargs):
    pass


async def test_losing_the_lock_hands_over_to_on_lost(fast_heartbeat):
    instance = await singleton_lock.claim_singleton(PROC)
    lost = asyncio.Event()

    async def on_lost():
        lost.set()

    loop_task = asyncio.create_task(singleton_lock.heartbeat_loop(PROC, instance, lambda: True, on_lost=on_lost))
    await asyncio.sleep(0.12)
    assert not lost.is_set(), "still the owner: nothing should happen"

    # Another instance takes over (e.g. claimed it after a stale heartbeat).
    await fast_heartbeat.execute(text("UPDATE process_heartbeats SET instance_id = 'someone-else' WHERE process_name = :p"), {"p": PROC})
    await fast_heartbeat.commit()

    await asyncio.wait_for(lost.wait(), timeout=2)
    await asyncio.wait_for(loop_task, timeout=2)  # the loop ends after handing over


async def test_a_heartbeat_that_cannot_renew_reports_a_lapse_then_recovery(fast_heartbeat, monkeypatch):
    instance = await singleton_lock.claim_singleton(PROC)
    events = []
    running = True

    async def on_lapse(lapsed):
        events.append(lapsed)

    real_session = singleton_lock.AsyncSessionLocal

    def unreachable():
        raise ConnectionError("database unreachable")

    monkeypatch.setattr(singleton_lock, "AsyncSessionLocal", unreachable)
    loop_task = asyncio.create_task(singleton_lock.heartbeat_loop(PROC, instance, lambda: running, on_lapse=on_lapse))
    for _ in range(40):
        if events:
            break
        await asyncio.sleep(0.05)
    assert events == [True]

    monkeypatch.setattr(singleton_lock, "AsyncSessionLocal", real_session)
    for _ in range(40):
        if len(events) == 2:
            break
        await asyncio.sleep(0.05)
    assert events == [True, False]

    running = False
    await asyncio.wait_for(loop_task, timeout=2)


async def test_engine_pauses_entries_while_its_lock_lapses():
    engine = SimpleNamespace(order_manager=SimpleNamespace(entries_paused_reason=None))

    await TradingEngine._on_lock_lapse(engine, True)
    assert engine.order_manager.entries_paused_reason == "engine lock lease lapsed"
    await TradingEngine._on_lock_lapse(engine, False)
    assert engine.order_manager.entries_paused_reason is None


async def test_paused_entries_are_never_sent(om, monkeypatch):
    sent = []
    real_place = om.broker.place_order

    async def spy(*args, **kwargs):
        sent.append(kwargs.get("client_order_id"))
        return await real_place(*args, **kwargs)

    monkeypatch.setattr(om.broker, "place_order", spy)
    om.entries_paused_reason = "engine lock lease lapsed"

    outcome = await om.submit_entry(_entry("ZZEXP1USDT"))

    assert outcome.blocked_reason == "engine lock lease lapsed"
    assert sent == []
    assert om.position_store.committed_count() == 0
