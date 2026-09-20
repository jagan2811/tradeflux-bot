import asyncio
import os
import uuid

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


async def heartbeat_loop(process_name: str, instance_id: str, is_running) -> None:
    """
    Refreshes this instance's heartbeat every HEARTBEAT_INTERVAL_SECONDS.
    `is_running` is a zero-arg callable checked each cycle (matches the
    self.is_running attribute pattern used by TradingEngine/SystemMonitor).
    Logs CRITICAL (but does not self-terminate) if another instance has
    somehow taken over the lock out from under this one.
    """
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
                if result.fetchone() is None:
                    message = (
                        f"Singleton lock for '{process_name}' is no longer held by this "
                        f"instance ({instance_id}) — another instance has taken over. "
                        f"This process should be stopped."
                    )
                    logger.critical(message)
                    await send_alert(f"'{process_name}' lock taken over", message)
        except Exception as e:
            logger.error(f"Heartbeat refresh failed for '{process_name}': {e}")
