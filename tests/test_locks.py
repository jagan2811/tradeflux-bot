"""
Unit tests for execution/oms/locks.py's PerKeyLock -- the per-(bot_id,
symbol) mutual-exclusion mechanism that fixes ORDER_LIFECYCLE_AUDIT.md's
R1-R5 (no locking layer around order mutations). No DB/broker involved.
"""
import asyncio

import pytest

from execution.oms.locks import PerKeyLock


async def test_same_key_serializes_concurrent_holders():
    locks = PerKeyLock()
    active = 0
    max_active = 0

    async def worker(delay):
        nonlocal active, max_active
        async with locks.get(1, "BTCUSDT"):
            active += 1
            max_active = max(max_active, active)
            await asyncio.sleep(delay)
            active -= 1

    await asyncio.gather(worker(0.02), worker(0.02), worker(0.02))
    assert max_active == 1, "same-key holders must never run concurrently"


async def test_different_keys_run_concurrently():
    locks = PerKeyLock()
    active = 0
    max_active = 0

    async def worker(bot_id, delay):
        nonlocal active, max_active
        async with locks.get(bot_id, "BTCUSDT"):
            active += 1
            max_active = max(max_active, active)
            await asyncio.sleep(delay)
            active -= 1

    await asyncio.gather(worker(1, 0.03), worker(2, 0.03), worker(3, 0.03))
    assert max_active == 3, "different (bot_id, symbol) keys must not block each other"


async def test_different_symbol_same_bot_is_a_different_key():
    locks = PerKeyLock()
    assert locks.get(1, "BTCUSDT") is locks.get(1, "BTCUSDT")
    assert locks.get(1, "BTCUSDT") is not locks.get(1, "ETHUSDT")
    assert locks.get(1, "BTCUSDT") is not locks.get(2, "BTCUSDT")


async def test_same_task_can_reenter_its_own_lock():
    """
    A plain asyncio.Lock would deadlock here. This matters for real
    behavior, not just convenience: the live broker can deliver a market
    order's fill via the user-data-stream before the placing REST call
    itself returns, and OrderManager._place_and_track's synchronous
    post-ack handling must safely coexist with that same-task reentry --
    see test_order_manager_integration.py's
    test_racing_execution_report_does_not_close_a_freshly_opened_position.
    """
    locks = PerKeyLock()

    async def outer():
        async with locks.get(1, "BTCUSDT"):
            async with locks.get(1, "BTCUSDT"):
                async with locks.get(1, "BTCUSDT"):
                    return "reentered three levels deep, ok"

    result = await asyncio.wait_for(outer(), timeout=1)
    assert result == "reentered three levels deep, ok"


async def test_lock_is_fully_released_after_reentrant_block_exits():
    """The depth counter must unwind correctly -- a second, different task
    must be able to acquire the lock once the (multiply-reentered) owner
    has exited all of its nested `async with` blocks, not just the first."""
    locks = PerKeyLock()
    events = []

    async def owner():
        async with locks.get(1, "BTCUSDT"):
            async with locks.get(1, "BTCUSDT"):
                events.append("owner-inner")
            events.append("owner-outer-still-held")
            await asyncio.sleep(0.02)
        events.append("owner-released")

    async def other():
        await asyncio.sleep(0.005)  # ensure owner acquires first
        async with locks.get(1, "BTCUSDT"):
            events.append("other-acquired")

    await asyncio.gather(owner(), other())
    assert events == ["owner-inner", "owner-outer-still-held", "owner-released", "other-acquired"]


async def test_different_task_blocks_until_owner_releases():
    locks = PerKeyLock()
    events = []

    async def holder():
        async with locks.get(1, "BTCUSDT"):
            events.append("holder-in")
            await asyncio.sleep(0.05)
            events.append("holder-out")

    async def waiter():
        await asyncio.sleep(0.01)  # let holder acquire first
        async with locks.get(1, "BTCUSDT"):
            events.append("waiter-in")

    await asyncio.gather(holder(), waiter())
    assert events == ["holder-in", "holder-out", "waiter-in"]


async def test_lock_released_even_when_block_raises():
    locks = PerKeyLock()

    with pytest.raises(ValueError):
        async with locks.get(1, "BTCUSDT"):
            raise ValueError("boom")

    # Must not be stuck held -- a fresh acquire should succeed immediately.
    acquired = False

    async def try_acquire():
        nonlocal acquired
        async with locks.get(1, "BTCUSDT"):
            acquired = True

    await asyncio.wait_for(try_acquire(), timeout=1)
    assert acquired is True
