import asyncio
import os
import time
import uuid
from typing import Awaitable, Callable, Optional

from sqlalchemy import text

from database.connection import AsyncSessionLocal
from core.logging import setup_logger
from core.alerting import send_alert

logger = setup_logger("SingletonLock")

# How long a heartbeat can go unrefreshed before another instance is
# allowed to claim the same process name (a crashed process's last
# heartbeat becomes claimable after this long, rather than locking the
# name out forever).
STALE_AFTER_SECONDS = 30
HEARTBEAT_INTERVAL_SECONDS = 10
# Renewal older than this is treated as a lapse: another instance may claim
# the lock once it's STALE_AFTER_SECONDS old. See heartbeat_loop.
LAPSE_AFTER_SECONDS = 20


class ProcessAlreadyRunning(Exception):
    """Raised when another instance's heartbeat for this process name is still fresh."""


def _wrapper_pid() -> "int | None":
    """
    This process's parent PID, but ONLY when NXS_RESTART_WRAPPER marks
    that parent as a disposable `cmd /k` window scripts/restart_helper.py
    created and owns -- never an arbitrary ancestor (a manually-started
    process's parent could be the user's own terminal, which must never
    be a kill target). restart_helper.py sets this env var on every
    process it launches, so it's absent only for the very first
    manually-started instance before this restart mechanism has run once.
    """
    if os.environ.get("NXS_RESTART_WRAPPER"):
        return os.getppid()
    return None


async def claim_singleton(process_name: str) -> str:
    """
    Atomically claims the DB-backed singleton lock for this process name,
    or raises ProcessAlreadyRunning if a live instance already holds it.

    Targets the exact bug that let two trading_engine.py processes run
    against the same live account simultaneously — confirmed live: with
    each holding its own disconnected position_store, this let a real
    exchange position flip LONG/SHORT/LONG/SHORT four times in ~40 minutes
    before it was caught by hand.

    Uses a single INSERT ... ON CONFLICT ... WHERE statement rather than a
    read-then-write, so two processes starting at nearly the same instant
    can't both pass a staleness check before either commits (the failure
    mode of a naive check-then-claim approach).
    """
    instance_id = str(uuid.uuid4())
    async with AsyncSessionLocal() as session:
        result = await session.execute(text("""
            INSERT INTO process_heartbeats (process_name, instance_id, started_at, updated_at, pid, wrapper_pid)
            VALUES (:process_name, :instance_id, NOW(), NOW(), :pid, :wrapper_pid)
            ON CONFLICT (process_name) DO UPDATE SET
                instance_id = EXCLUDED.instance_id,
                started_at = EXCLUDED.started_at,
                updated_at = EXCLUDED.updated_at,
                pid = EXCLUDED.pid,
                wrapper_pid = EXCLUDED.wrapper_pid
            WHERE process_heartbeats.updated_at < NOW() - INTERVAL ':stale_seconds seconds'
            RETURNING instance_id
        """.replace(":stale_seconds", str(STALE_AFTER_SECONDS))), {
            "process_name": process_name,
            "instance_id": instance_id,
            "pid": os.getpid(),
            "wrapper_pid": _wrapper_pid(),
        })
        await session.commit()
        claimed = result.fetchone()

    if claimed is None:
        message = (
            f"Another instance of '{process_name}' already holds a fresh heartbeat "
            f"(refreshed within the last {STALE_AFTER_SECONDS}s). Refusing to start a "
            f"second instance — this is exactly the bug that let two engines trade "
            f"the same account at once. If you're certain no other instance is really "
            f"running, wait {STALE_AFTER_SECONDS}s for the old heartbeat to go stale, "
            f"or clear it manually: DELETE FROM process_heartbeats WHERE process_name = '{process_name}';"
        )
        await send_alert(f"Refused duplicate '{process_name}' instance", message)
        raise ProcessAlreadyRunning(message)

    logger.info(f"Claimed singleton lock for '{process_name}' as instance {instance_id}.")
    return instance_id


async def register_pid(process_name: str) -> None:
    """
    Records this process's PID under process_name without the exclusivity
    check claim_singleton() enforces — for api_server.py, which the OS
    itself already keeps to one instance (a second one can't bind the same
    port), so there's nothing here to protect against. Exists purely so
    /api/system/restart-all can find api_server's own PID the same way it
    finds trading_engine's and monitor_loop's.
    """
    async with AsyncSessionLocal() as session:
        await session.execute(text("""
            INSERT INTO process_heartbeats (process_name, instance_id, started_at, updated_at, pid, wrapper_pid)
            VALUES (:process_name, :instance_id, NOW(), NOW(), :pid, :wrapper_pid)
            ON CONFLICT (process_name) DO UPDATE SET
                instance_id = EXCLUDED.instance_id,
                started_at = EXCLUDED.started_at,
                updated_at = EXCLUDED.updated_at,
                pid = EXCLUDED.pid,
                wrapper_pid = EXCLUDED.wrapper_pid
        """), {
            "process_name": process_name,
            "instance_id": str(uuid.uuid4()),
            "pid": os.getpid(),
            "wrapper_pid": _wrapper_pid(),
        })
        await session.commit()
    logger.info(f"Registered PID {os.getpid()} for '{process_name}'.")


async def heartbeat_loop(
    process_name: str,
    instance_id: str,
    is_running: Callable[[], bool],
    on_lost: Optional[Callable[[], Awaitable[None]]] = None,
    on_lapse: Optional[Callable[[bool], Awaitable[None]]] = None,
) -> None:
    """
    Refreshes this instance's heartbeat every HEARTBEAT_INTERVAL_SECONDS.
    `is_running` is a zero-arg callable checked each cycle (matches the
    self.is_running attribute pattern used by TradingEngine/SystemMonitor).

    on_lost() runs once, and the loop ends, when another instance has taken
    the lock over: this process must stop acting as the owner. Previously it
    only logged CRITICAL and kept going, so two engines could trade the same
    account.

    on_lapse(True) runs when the heartbeat hasn't been renewed for
    LAPSE_AFTER_SECONDS (the database is unreachable, say) -- close enough to
    STALE_AFTER_SECONDS that another instance could claim the lock soon, so
    the caller should stop doing anything only the owner may do.
    on_lapse(False) runs once renewal succeeds again.
    """
    last_renewed = time.monotonic()
    lapsed = False
    while is_running():
        await asyncio.sleep(HEARTBEAT_INTERVAL_SECONDS)
        try:
            async with AsyncSessionLocal() as session:
                result = await session.execute(text("""
                    UPDATE process_heartbeats SET updated_at = NOW()
                    WHERE process_name = :process_name AND instance_id = :instance_id
                    RETURNING instance_id
                """), {"process_name": process_name, "instance_id": instance_id})
                await session.commit()
                held = result.fetchone() is not None
            if not held:
                message = (
                    f"Singleton lock for '{process_name}' is no longer held by this "
                    f"instance ({instance_id}) -- another instance has taken over. "
                    f"This instance is stopping."
                )
                logger.critical(message)
                await send_alert(f"'{process_name}' lock taken over", message)
                if on_lost is not None:
                    await on_lost()
                return
            last_renewed = time.monotonic()
            if lapsed:
                lapsed = False
                logger.warning(f"Heartbeat for '{process_name}' renewed again.")
                if on_lapse is not None:
                    await on_lapse(False)
        except Exception as e:
            logger.error(f"Heartbeat refresh failed for '{process_name}': {e}")
        if not lapsed and time.monotonic() - last_renewed > LAPSE_AFTER_SECONDS:
            lapsed = True
            logger.critical(
                f"Heartbeat for '{process_name}' not renewed for over {LAPSE_AFTER_SECONDS}s -- "
                f"another instance could claim the lock soon."
            )
            if on_lapse is not None:
                await on_lapse(True)


# How long another process's heartbeat may go quiet before it's reported
# as down, and how often to remind while it stays down. Its own heartbeat
# refreshes every HEARTBEAT_INTERVAL_SECONDS, so 60 s is six missed beats.
PEER_STALE_AFTER_SECONDS = 60
# A heartbeat row that's missing altogether (the supervisor deletes it when
# the process exits, then starts a new one ~5 s later) is only "down" once
# it has stayed missing this long -- every planned restart used to page
# "'monitor_loop' looks down (no heartbeat on record)".
PEER_MISSING_GRACE_SECONDS = 30
PEER_CHECK_INTERVAL_SECONDS = 15
PEER_REMIND_EVERY_SECONDS = 30 * 60


async def watch_heartbeat(process_name: str, is_running: Callable[[], bool], consequence: str) -> None:
    """
    Alerts when another process's heartbeat stops -- the engine watches the
    monitor and the monitor watches the engine, so a crash of either reaches
    the alert channel instead of only the dashboard. One alert when it goes
    down (with `consequence`: what isn't happening meanwhile), a reminder
    every PEER_REMIND_EVERY_SECONDS while it stays down, and one when it's
    back. Nothing is reported for the first PEER_STALE_AFTER_SECONDS after
    this watcher starts, so processes started together don't page each
    other, nor for a heartbeat missing less than PEER_MISSING_GRACE_SECONDS
    (a restart in progress). If this process can't read the database it says nothing about
    the other one -- that's its own heartbeat's problem.
    """
    started = time.monotonic()
    down_since: Optional[float] = None
    missing_since: Optional[float] = None
    last_alert = 0.0
    while is_running():
        await asyncio.sleep(PEER_CHECK_INTERVAL_SECONDS)
        try:
            async with AsyncSessionLocal() as session:
                age = (await session.execute(text("""
                    SELECT EXTRACT(EPOCH FROM (NOW() - updated_at)) FROM process_heartbeats
                    WHERE process_name = :process_name
                """), {"process_name": process_name})).scalar()
        except Exception as e:
            logger.error(f"Couldn't check the '{process_name}' heartbeat: {e}")
            continue

        now = time.monotonic()
        if age is None:
            missing_since = missing_since if missing_since is not None else now
            stale = now - missing_since >= PEER_MISSING_GRACE_SECONDS
        else:
            missing_since = None
            stale = float(age) > PEER_STALE_AFTER_SECONDS
        if stale and now - started < PEER_STALE_AFTER_SECONDS:
            continue
        if stale:
            quiet = (f"no heartbeat on record for {now - missing_since:.0f}s" if age is None
                     else f"no heartbeat for {float(age):.0f}s")
            if down_since is None:
                down_since = now
                last_alert = now
                logger.critical(f"'{process_name}' looks down ({quiet}).")
                await send_alert(f"'{process_name}' is down", f"{quiet} -- it may have crashed or been stopped. {consequence}")
            elif now - last_alert >= PEER_REMIND_EVERY_SECONDS:
                last_alert = now
                await send_alert(f"'{process_name}' is still down", f"{quiet}. {consequence}")
        elif down_since is not None:
            minutes = (now - down_since) / 60
            down_since = None
            logger.warning(f"'{process_name}' heartbeat is back.")
            await send_alert(f"'{process_name}' is back up", f"Its heartbeat resumed after about {minutes:.0f} min.")
