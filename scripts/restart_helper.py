"""
Ephemeral helper spawned (detached, no console of its own) by
apps/api/api_server.py's POST /api/system/restart-all. Runs standalone
rather than being imported, specifically so it keeps working when the
process that spawned it is the one it's about to kill (api_server
restarting itself) -- an in-process "kill myself then relaunch" can't
outlive the process doing the killing.

Usage:
    python restart_helper.py <delay_before_kill_seconds> <process_name> <old_pid> <old_wrapper_pid> <relaunch_arg>...

old_pid <= 0 means "nothing to kill" (e.g. the process never registered
a PID) -- relaunch proceeds anyway. old_wrapper_pid <= 0 means "no
wrapper window to close" (the very first manually-started instance,
before this restart mechanism ever ran).
"""
import asyncio
import os
import subprocess
import sys
import time
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))


def _process_still_alive(pid: int) -> bool:
    result = subprocess.run(
        ["tasklist", "/FI", f"PID eq {pid}"],
        capture_output=True, text=True,
    )
    return str(pid) in result.stdout


async def _clear_stale_lock(process_name: str, pid: int) -> None:
    """
    Deletes this process's singleton-lock row now that we've confirmed
    the PID it belongs to is actually dead. Without this,
    core.singleton_lock.claim_singleton() sees the row's updated_at as
    still "fresh" -- the process was heartbeating normally right up
    until we killed it -- and refuses the replacement for up to
    STALE_AFTER_SECONDS (30s), which looked exactly like "stopped
    everything and never started it back up." Scoped to the specific pid
    we just confirmed dead, not a blanket delete, so a genuinely new
    instance that (implausibly) already re-claimed the row in the last
    instant isn't clobbered.
    """
    from database.connection import AsyncSessionLocal
    from sqlalchemy import text

    async with AsyncSessionLocal() as session:
        await session.execute(
            text("DELETE FROM process_heartbeats WHERE process_name = :name AND pid = :pid"),
            {"name": process_name, "pid": pid},
        )
        await session.commit()


def main() -> None:
    delay_before_kill = float(sys.argv[1])
    process_name = sys.argv[2]
    old_pid = int(sys.argv[3])
    old_wrapper_pid = int(sys.argv[4])
    relaunch_args = sys.argv[5:]

    # Gives the target process (when it's the one that spawned us, i.e.
    # api_server restarting itself) time to finish flushing its HTTP
    # response over the already-open connection before we pull the rug.
    if delay_before_kill > 0:
        time.sleep(delay_before_kill)

    if old_pid > 0:
        # Deliberately NOT /T (kill whole tree) on either kill below: this
        # script -- and every replacement process it spawns further down
        # -- is itself a descendant of api_server (that's how it got
        # launched), so /T against api_server's own pid (or its wrapper)
        # would recursively kill this helper and everything it just
        # started, including the brand-new trading_engine/monitor_loop
        # replacements spawned moments earlier as api_server's
        # grandchildren. Confirmed live: with /T, every restart killed
        # all 3 processes and none came back. A single-PID (non-tree)
        # kill can't cascade like that, which is exactly why two of them
        # are needed here instead of one /T -- old_pid is the actual
        # python process, old_wrapper_pid (if any) is the `cmd /k` window
        # it runs inside, and killing the process alone left that window
        # open forever with a dead prompt (confirmed live from the
        # screenshot that reported this).
        subprocess.run(["taskkill", "/F", "/PID", str(old_pid)], capture_output=True)
        if old_wrapper_pid > 0:
            subprocess.run(["taskkill", "/F", "/PID", str(old_wrapper_pid)], capture_output=True)
        time.sleep(0.5)
        # Only clear the lock once the PID is CONFIRMED gone -- if
        # taskkill somehow didn't actually kill it (permissions, a
        # protected handle, whatever), leaving the row alone means the
        # replacement fails closed (refused by claim_singleton) instead
        # of risking two live instances trading the same account at once.
        if not _process_still_alive(old_pid):
            try:
                asyncio.run(_clear_stale_lock(process_name, old_pid))
            except Exception:
                pass  # best-effort -- claim_singleton's 30s staleness window is still a fallback

    # Extra buffer so Windows actually releases the port/file handles
    # before the replacement tries to bind them.
    time.sleep(1.5)

    # Wrapped in `cmd /k` rather than spawned directly: a bare python.exe
    # target under CREATE_NEW_CONSOLE closes its window the instant the
    # process exits, whether that's a crash-on-startup or anything else --
    # with a background worker that's supposed to run forever, a window
    # that vanishes in under a second IS the crash, but /k keeps it open
    # so the traceback is actually readable instead of a blink-and-it's-gone
    # flash with no diagnostic trail.
    #
    # NXS_RESTART_WRAPPER tells the process being launched (via
    # core.singleton_lock._wrapper_pid) that its own parent is THIS
    # disposable cmd window, not some arbitrary ancestor -- so the NEXT
    # restart knows it's safe to close that window by PID instead of
    # leaving it stranded like this one.
    subprocess.Popen(
        ["cmd", "/k", *relaunch_args],
        cwd=str(PROJECT_ROOT),
        creationflags=subprocess.CREATE_NEW_CONSOLE,
        env={**os.environ, "NXS_RESTART_WRAPPER": "1"},
    )


if __name__ == "__main__":
    main()
