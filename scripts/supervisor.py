"""
Keeps the bot's three processes running -- api_server, monitor_loop and
trading_engine -- independently of whatever terminal or session started
them. Confirmed need: all three had been started from a Claude Code
session, were killed together when that session's processes were cleaned
up, and the bot sat offline for six hours with no alert (each process
watches the other's heartbeat, which can't help when both go at once).

What it does:
  - starts the three with no console window, logging to logs/<name>.log;
  - restarts any that exits, after a back-off of 5 s doubling to 60 s (reset
    once a process has stayed up for 10 minutes), clearing the dead
    process's heartbeat row first so its replacement isn't refused by the
    singleton lock for 30 s;
  - sends an alert when a process exits unexpectedly;
  - ties the three to itself with a Windows job object, so stopping the
    supervisor (or it dying) stops them too -- no orphans left running
    beside the next supervisor's copies;
  - refuses to run twice (a named mutex);
  - pings its healthchecks.io check (HEALTHCHECK_SUPERVISOR_URL) every
    minute from a background thread -- the check that catches the whole PC
    going off, asleep or offline -- reporting a failure when a process has
    been down for 2+ minutes (core/healthchecks.py).

Started hidden at logon, and re-checked every 5 minutes, by the "Nexus
Trading Bot" scheduled task -- install it with
scripts/install_supervisor_task.ps1. To run it by hand instead:
    python -m scripts.supervisor
"""
import asyncio
import ctypes
import os
import subprocess
import sys
import threading
import time
from ctypes import wintypes
from datetime import datetime
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

LOG_DIR = PROJECT_ROOT / "logs"
LOG_ROTATE_BYTES = 50 * 1024 * 1024
CHECK_EVERY_SECONDS = 5
BACKOFF_START_SECONDS = 5
BACKOFF_MAX_SECONDS = 60
HEALTHY_AFTER_SECONDS = 600

# Children run on python.exe (not pythonw) so their output can be captured;
# CREATE_NO_WINDOW keeps them from opening consoles.
_PYTHON = str(Path(sys.executable).with_name("python.exe"))
PROCESSES = {
    "api_server":     [_PYTHON, "-m", "uvicorn", "apps.api.api_server:app", "--host", "0.0.0.0", "--port", "8000"],
    "monitor_loop":   [_PYTHON, "-m", "apps.worker.monitor_loop"],
    "trading_engine": [_PYTHON, "-m", "apps.worker.trading_engine"],
    # Backtests and history downloads for the Backtesting screen; it runs at
    # below-normal priority and never touches live trading.
    "backtest_worker": [_PYTHON, "-m", "backtest.worker"],
}

kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
_ERROR_ALREADY_EXISTS = 183
_JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE = 0x2000
_JOB_OBJECT_EXTENDED_LIMIT_INFORMATION_CLASS = 9


class _IO_COUNTERS(ctypes.Structure):
    _fields_ = [(n, ctypes.c_ulonglong) for n in (
        "ReadOperationCount", "WriteOperationCount", "OtherOperationCount",
        "ReadTransferCount", "WriteTransferCount", "OtherTransferCount")]


class _JOBOBJECT_BASIC_LIMIT_INFORMATION(ctypes.Structure):
    _fields_ = [
        ("PerProcessUserTimeLimit", ctypes.c_longlong), ("PerJobUserTimeLimit", ctypes.c_longlong),
        ("LimitFlags", wintypes.DWORD), ("MinimumWorkingSetSize", ctypes.c_size_t),
        ("MaximumWorkingSetSize", ctypes.c_size_t), ("ActiveProcessLimit", wintypes.DWORD),
        ("Affinity", ctypes.c_size_t), ("PriorityClass", wintypes.DWORD), ("SchedulingClass", wintypes.DWORD),
    ]


class _JOBOBJECT_EXTENDED_LIMIT_INFORMATION(ctypes.Structure):
    _fields_ = [
        ("BasicLimitInformation", _JOBOBJECT_BASIC_LIMIT_INFORMATION), ("IoInfo", _IO_COUNTERS),
        ("ProcessMemoryLimit", ctypes.c_size_t), ("JobMemoryLimit", ctypes.c_size_t),
        ("PeakProcessMemoryUsed", ctypes.c_size_t), ("PeakJobMemoryUsed", ctypes.c_size_t),
    ]


def log(message: str) -> None:
    line = f"[{datetime.now():%Y-%m-%d %H:%M:%S}] {message}\n"
    with open(LOG_DIR / "supervisor.log", "a", encoding="utf-8") as f:
        f.write(line)


def _single_instance() -> bool:
    """Holds a named mutex for the life of the process; False if another
    supervisor already holds it."""
    global _mutex
    _mutex = kernel32.CreateMutexW(None, False, "Local\\NexusTradingBotSupervisor")
    return ctypes.get_last_error() != _ERROR_ALREADY_EXISTS


def _kill_on_close_job():
    job = kernel32.CreateJobObjectW(None, None)
    info = _JOBOBJECT_EXTENDED_LIMIT_INFORMATION()
    info.BasicLimitInformation.LimitFlags = _JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
    if not kernel32.SetInformationJobObject(job, _JOB_OBJECT_EXTENDED_LIMIT_INFORMATION_CLASS,
                                            ctypes.byref(info), ctypes.sizeof(info)):
        log(f"Couldn't configure the job object (error {ctypes.get_last_error()}); children won't stop with the supervisor.")
    return job


def _open_log(name: str):
    path = LOG_DIR / f"{name}.log"
    if path.exists() and path.stat().st_size > LOG_ROTATE_BYTES:
        rotated = LOG_DIR / f"{name}.log.1"
        rotated.unlink(missing_ok=True)
        path.rename(rotated)
    return open(path, "ab")


async def _clear_heartbeat(process_name: str, pid: int) -> None:
    """Removes a dead process's singleton-lock row (only if it's still that
    pid's) so its replacement can claim the lock straight away."""
    import asyncpg
    from core.config.settings import settings

    conn = await asyncpg.connect(host=settings.DB_HOST, port=settings.DB_PORT, user=settings.DB_USER,
                                 password=settings.DB_PASSWORD, database=settings.DB_NAME, timeout=10)
    try:
        await conn.execute("DELETE FROM process_heartbeats WHERE process_name = $1 AND pid = $2", process_name, pid)
    finally:
        await conn.close()


def _restart_was_requested() -> bool:
    """True within a minute of the dashboard's "Restart all" (see
    apps/api/api_server.py restart_all_processes, which leaves this marker)."""
    marker = LOG_DIR / ".restart_requested"
    return marker.exists() and time.time() - marker.stat().st_mtime < 60


def _alert(title: str, message: str) -> None:
    try:
        from core.alerting import send_alert
        asyncio.run(send_alert(title, message))
    except Exception as e:
        log(f"Alert failed ({title}): {e}")


def _healthcheck_thread(children: list) -> None:
    """Pings the supervisor's uptime check every minute (a daemon thread, so a
    slow ping never delays a restart)."""
    try:
        from core.config.settings import settings
        from core.healthchecks import PING_EVERY_SECONDS, HealthcheckPinger, supervisor_problem
    except Exception as e:
        log(f"Healthcheck disabled: {e}")
        return
    pinger = HealthcheckPinger("supervisor", settings.HEALTHCHECK_SUPERVISOR_URL)
    if not pinger.enabled:
        return
    log("Pinging the supervisor's uptime check every minute.")
    reachable = True
    while True:
        now = time.monotonic()
        problem = supervisor_problem({c.name: now - c.down_since for c in children if c.down_since is not None})
        before = pinger.last_ok
        delivered = pinger.ping_sync(ok=problem is None, reason=problem)
        # Its shared logger has no console under pythonw -- note changes here.
        if delivered and pinger.last_ok != before:
            log(f"Uptime check: reporting {'healthy' if pinger.last_ok else f'a failure -- {problem}'}.")
        if delivered != reachable:
            reachable = delivered
            log("Uptime check: ping URL reachable again." if delivered
                else "Uptime check: couldn't reach the ping URL (will keep trying).")
        time.sleep(PING_EVERY_SECONDS)


class Child:
    def __init__(self, name: str, command: list):
        self.name, self.command = name, command
        self.proc = None
        # When it went down (monotonic), None while running -- for the uptime check.
        self.down_since = None
        self.started_at = 0.0
        self.failures = 0
        self.next_start = 0.0
        self.log_file = None

    def start(self, job) -> None:
        self.log_file = _open_log(self.name)
        env = {**os.environ, "PYTHONIOENCODING": "utf-8", "NXS_SUPERVISED": "1"}
        self.proc = subprocess.Popen(
            self.command, cwd=str(PROJECT_ROOT), env=env,
            stdout=self.log_file, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL,
            creationflags=subprocess.CREATE_NO_WINDOW,
        )
        if not kernel32.AssignProcessToJobObject(job, int(self.proc._handle)):
            log(f"{self.name}: couldn't add pid {self.proc.pid} to the job object (error {ctypes.get_last_error()}).")
        self.started_at = time.monotonic()
        self.down_since = None
        log(f"Started {self.name} (pid {self.proc.pid}).")

    def check(self, job) -> None:
        now = time.monotonic()
        if self.proc is None:
            if now >= self.next_start:
                self.start(job)
            return
        code = self.proc.poll()
        if code is None:
            if self.failures and now - self.started_at > HEALTHY_AFTER_SECONDS:
                self.failures = 0
            return

        uptime = now - self.started_at
        pid = self.proc.pid
        self.proc = None
        self.down_since = now
        if self.log_file:
            self.log_file.close()
        self.failures += 1
        delay = min(BACKOFF_MAX_SECONDS, BACKOFF_START_SECONDS * 2 ** (self.failures - 1))
        self.next_start = now + delay
        log(f"{self.name} (pid {pid}) exited with code {code} after {uptime:.0f}s -- restarting in {delay}s.")
        try:
            asyncio.run(_clear_heartbeat(self.name, pid))
        except Exception as e:
            log(f"Couldn't clear {self.name}'s heartbeat row: {e}")
        if _restart_was_requested():
            # The dashboard's "Restart all" -- expected, so come straight back and stay quiet.
            self.failures = 0
            self.next_start = now + 1
            return
        # One alert per crash streak, then every 10th, so a crash loop doesn't flood the channel.
        if self.failures == 1 or self.failures % 10 == 0:
            _alert(f"'{self.name}' stopped -- restarting",
                   f"It exited with code {code} after {uptime:.0f}s (restart #{self.failures}). "
                   f"The supervisor restarts it in {delay}s. Details: logs/{self.name}.log")


def main() -> None:
    LOG_DIR.mkdir(exist_ok=True)
    if not _single_instance():
        log("Another supervisor is already running -- exiting.")
        return
    job = _kill_on_close_job()
    log(f"Supervisor started (pid {os.getpid()}).")
    children = [Child(name, command) for name, command in PROCESSES.items()]
    for i, child in enumerate(children):
        child.next_start = time.monotonic() + (3 if i else 0)   # the API first, the workers just after
    threading.Thread(target=_healthcheck_thread, args=(children,), daemon=True, name="healthcheck").start()
    while True:
        for child in children:
            try:
                child.check(job)
            except Exception as e:
                log(f"{child.name}: supervisor error: {e}")
        time.sleep(CHECK_EVERY_SECONDS)


if __name__ == "__main__":
    main()
