"""
Background loops that can't die unnoticed (#23 in
SAFETY_AUDIT_2026-10-02_REVISED.md). The engine runs about 27 of them --
reconciliation, the emergency loop, the take-profit/stop-loss guard, the
settings polls -- and each used to be a bare asyncio.create_task: one that
crashed or returned simply stopped, with nothing logged, alerted or shown.

TaskSupervisor starts each from a factory (a coroutine can't be run twice),
and when one ends while the process is running: logs why (with the
traceback), alerts (at most every ALERT_EVERY_SECONDS per loop), and starts
it again after a back-off of RESTART_FIRST_SECONDS doubling to
RESTART_MAX_SECONDS. down() lists the loops not running right now, for the
dashboard and the healthcheck.
"""
import asyncio
import time
from typing import Awaitable, Callable, Dict, List, Optional

from core.alerting import send_alert
from core.logging import setup_logger

logger = setup_logger("TaskSupervisor")

RESTART_FIRST_SECONDS = 5.0
RESTART_MAX_SECONDS = 60.0
# A loop that has run this long since its last start counts as healthy again
# (its back-off starts over).
HEALTHY_AFTER_SECONDS = 600.0
ALERT_EVERY_SECONDS = 600.0


class TaskSupervisor:
    def __init__(self, process_name: str, is_running: Callable[[], bool]):
        self._process = process_name
        self._is_running = is_running
        self._factories: Dict[str, Callable[[], Awaitable]] = {}
        self._tasks: Dict[str, asyncio.Task] = {}
        self._started_at: Dict[str, float] = {}
        self._failures: Dict[str, int] = {}
        self._last_alert: Dict[str, float] = {}
        # name -> why it's not running, while it waits to restart.
        self._down: Dict[str, str] = {}
        self._helpers = set()

    def start(self, name: str, factory: Callable[[], Awaitable]) -> asyncio.Task:
        """Runs factory() as the background loop `name`, restarting it whenever it ends."""
        self._factories[name] = factory
        return self._launch(name)

    def _launch(self, name: str) -> asyncio.Task:
        task = asyncio.create_task(self._factories[name](), name=f"{self._process}:{name}")
        self._tasks[name] = task
        self._started_at[name] = time.monotonic()
        self._down.pop(name, None)
        task.add_done_callback(lambda t, name=name: self._on_done(name, t))
        return task

    def down(self) -> List[str]:
        """Loops not running right now, with why -- for the dashboard and healthcheck."""
        return [f"{name} ({why})" for name, why in sorted(self._down.items())]

    def _on_done(self, name: str, task: asyncio.Task) -> None:
        if not self._is_running():
            return                                   # shutting down: loops are meant to end
        error = None if task.cancelled() else task.exception()
        if task.cancelled():
            why = "cancelled"
        elif error is not None:
            why = f"crashed: {type(error).__name__}: {error}"
        else:
            why = "stopped"
        logger.critical(f"[LOOP DOWN] {self._process} loop '{name}' {why}.", exc_info=error)

        if time.monotonic() - self._started_at.get(name, 0.0) >= HEALTHY_AFTER_SECONDS:
            self._failures[name] = 0
        self._failures[name] = self._failures.get(name, 0) + 1
        delay = min(RESTART_MAX_SECONDS, RESTART_FIRST_SECONDS * 2 ** (self._failures[name] - 1))
        self._down[name] = f"{why}; restarting in {delay:.0f}s"
        self._spawn(self._restart_later(name, why, delay))

    async def _restart_later(self, name: str, why: str, delay: float) -> None:
        now = time.monotonic()
        if now - self._last_alert.get(name, -ALERT_EVERY_SECONDS) >= ALERT_EVERY_SECONDS:
            self._last_alert[name] = now
            await send_alert(
                f"Background loop '{name}' stopped -- restarting",
                f"The {self._process}'s '{name}' loop {why}. It restarts in {delay:.0f}s; what it does isn't "
                f"happening meanwhile. Details in logs/{self._process}.log.",
            )
        await asyncio.sleep(delay)
        if self._is_running():
            logger.warning(f"[LOOP RESTART] {self._process} loop '{name}' starting again.")
            self._launch(name)

    def _spawn(self, coro) -> None:
        task = asyncio.create_task(coro)
        self._helpers.add(task)
        task.add_done_callback(self._helpers.discard)

    def task(self, name: str) -> Optional[asyncio.Task]:
        return self._tasks.get(name)
