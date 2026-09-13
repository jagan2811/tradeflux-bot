import asyncio
from collections import defaultdict
from typing import Dict, Optional, Tuple


class _ReentrantAsyncLock:
    """
    An async context manager around asyncio.Lock that the SAME asyncio
    Task may re-acquire without blocking on itself, while any OTHER task
    still blocks normally until the holder has released it as many times
    as it acquired it.

    Needed because a plain asyncio.Lock is not reentrant, and OrderManager
    can legitimately re-enter a lock it already holds within the SAME
    task -- not as a bug, but as a real, tested scenario: the live broker
    can deliver a market order's fill via the user-data-stream before the
    placing REST call itself returns, and _place_and_track's synchronous
    post-ack handling must safely coexist with that. The regression test
    for exactly this (test_racing_execution_report_does_not_close_a_freshly_opened_position)
    simulates it by calling the public, lock-acquiring on_execution_report
    synchronously from inside a mocked broker.place_order, itself invoked
    from within submit_entry's already-held lock -- a same-task
    reentrant call. A plain asyncio.Lock deadlocks here; this doesn't.
    """

    def __init__(self):
        self._lock = asyncio.Lock()
        self._owner: Optional[asyncio.Task] = None
        self._depth = 0

    async def __aenter__(self) -> "_ReentrantAsyncLock":
        current = asyncio.current_task()
        if current is not None and self._owner is current:
            self._depth += 1
            return self
        await self._lock.acquire()
        self._owner = current
        self._depth = 1
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        self._depth -= 1
        if self._depth == 0:
            self._owner = None
            self._lock.release()


class PerKeyLock:
    """
    One reentrant lock per (bot_id, symbol) pair, created lazily and kept
    for the process lifetime (a handful of live keys at any time, never
    unbounded in practice since it tracks active bots/symbols).

    Serializes every order/position mutation for a given position so a
    strategy's entry, a dashboard modify/close request, a live fill
    callback, and reconciliation can never interleave on the same
    (bot_id, symbol) -- see ORDER_LIFECYCLE_AUDIT.md's R1-R5 ("no locking
    layer... around order mutations beyond the coarse process-singleton").
    Different keys are fully independent -- locking one (bot, symbol)
    never blocks another, so this doesn't serialize the whole engine.

    Safe to create/acquire without an extra guard around the dict lookup:
    asyncio is single-threaded, and defaultdict's factory call plus
    __setitem__ on a missing key happen synchronously with no `await` in
    between, so two "concurrent" coroutines asking for the same new key
    can never race each other into creating two different lock objects.
    """

    def __init__(self):
        self._locks: Dict[Tuple[int, str], _ReentrantAsyncLock] = defaultdict(_ReentrantAsyncLock)

    def get(self, bot_id: int, symbol: str) -> _ReentrantAsyncLock:
        return self._locks[(bot_id, symbol)]
