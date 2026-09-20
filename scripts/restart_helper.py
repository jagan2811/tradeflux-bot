"""
Ephemeral helper spawned (detached, no console of its own) by
apps/api/api_server.py's POST /api/system/restart-all. Runs standalone
rather than being imported, specifically so it keeps working when the
process that spawned it is the one it's about to kill (api_server
restarting itself) -- an in-process "kill myself then relaunch" can't
outlive the process doing the killing.

Usage:
    python restart_helper.py <delay_before_kill_seconds> <old_pid> <relaunch_arg>...

old_pid <= 0 means "nothing to kill" (e.g. the process never registered
a PID) -- relaunch proceeds anyway.
"""
import subprocess
import sys
import time
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent


def main() -> None:
    delay_before_kill = float(sys.argv[1])
    old_pid = int(sys.argv[2])
    relaunch_args = sys.argv[3:]

    # Gives the target process (when it's the one that spawned us, i.e.
    # api_server restarting itself) time to finish flushing its HTTP
    # response over the already-open connection before we pull the rug.
    if delay_before_kill > 0:
        time.sleep(delay_before_kill)

    if old_pid > 0:
        # /T kills the whole process tree, not just the top PID -- matters
        # for uvicorn, which can spawn worker subprocesses. Errors ignored:
        # the process may already be gone (crashed, or manually stopped).
        subprocess.run(["taskkill", "/F", "/T", "/PID", str(old_pid)], capture_output=True)

    # Extra buffer so Windows actually releases the port/file handles
    # before the replacement tries to bind them.
    time.sleep(1.5)

    subprocess.Popen(
        relaunch_args,
        cwd=str(PROJECT_ROOT),
        creationflags=subprocess.CREATE_NEW_CONSOLE,
    )


if __name__ == "__main__":
    main()
