"""
The backtest worker: runs queued backtests and history downloads one at a
time, under scripts/supervisor.py like the other processes.

    python -m backtest.worker

Runs at below-normal CPU priority so a long backtest never slows the live
engine, holds the "backtest_worker" singleton lock (one worker, so one
backtest's ~2.5 GB at a time), and wakes on the "backtest" NOTIFY channel
the API signals when it queues work, polling every few seconds as well.
It never imports the live broker, OMS or engine (tests enforce that).
"""
import asyncio
import os
import sys

import asyncpg

from backtest import service
from core.config.settings import settings
from core.logging import setup_logger
from core.singleton_lock import claim_singleton, heartbeat_loop

logger = setup_logger("BacktestWorker")

PROCESS_NAME = "backtest_worker"
POLL_SECONDS = 3.0


def lower_priority() -> None:
    """Below-normal CPU priority (Windows), so backtests yield to trading."""
    if sys.platform != "win32":
        try:
            os.nice(10)
        except Exception:
            pass
        return
    import ctypes
    from ctypes import wintypes
    below_normal = 0x00004000
    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    # HANDLE is pointer-sized: without these declarations ctypes passes the
    # current-process pseudo-handle as a 32-bit int and Windows rejects it.
    kernel32.GetCurrentProcess.restype = wintypes.HANDLE
    kernel32.SetPriorityClass.argtypes = (wintypes.HANDLE, wintypes.DWORD)
    kernel32.SetPriorityClass.restype = wintypes.BOOL
    if not kernel32.SetPriorityClass(kernel32.GetCurrentProcess(), below_normal):
        logger.warning(f"Couldn't lower the backtest worker's priority (error {ctypes.get_last_error()}).")


class BacktestWorker:
    def __init__(self):
        self.is_running = False
        self.wake = asyncio.Event()

    async def _listen(self) -> None:
        """Wakes the loop the moment the API queues something; best-effort,
        the poll covers a dropped connection."""
        while self.is_running:
            conn = None
            try:
                conn = await asyncpg.connect(host=settings.DB_HOST, port=settings.DB_PORT, user=settings.DB_USER,
                                             password=settings.DB_PASSWORD, database=settings.DB_NAME)
                await conn.add_listener(service.CHANNEL, lambda *_: self.wake.set())
                while self.is_running:
                    await asyncio.sleep(15)
                    await conn.fetchval("SELECT 1")
            except Exception as e:
                logger.warning(f"Backtest queue listener unavailable, polling instead: {e}")
            finally:
                if conn is not None and not conn.is_closed():
                    await conn.close()
            await asyncio.sleep(10)

    async def _on_lock_lost(self) -> None:
        logger.critical("[LOCK LOST] Another backtest worker took over -- this one exits.")
        self.is_running = False
        os._exit(3)

    async def run_once(self) -> bool:
        """Runs the next queued download, else the next backtest; False if
        there was nothing to do."""
        job = await service.claim_next_download()
        if job is not None:
            await service.process_download(job)
            return True
        run = await service.claim_next_run()
        if run is not None:
            await service.process_run(run)
            return True
        return False

    async def run(self) -> None:
        lower_priority()
        instance_id = await claim_singleton(PROCESS_NAME)
        self.is_running = True
        asyncio.create_task(heartbeat_loop(PROCESS_NAME, instance_id, lambda: self.is_running, on_lost=self._on_lock_lost))
        interrupted = await service.fail_interrupted()
        if interrupted:
            logger.warning(f"{interrupted} backtest(s) were cut off by the last shutdown and are marked failed.")
        asyncio.create_task(self._listen())
        logger.info("Backtest worker ready.")
        while self.is_running:
            try:
                if await self.run_once():
                    continue
            except Exception as e:
                logger.error(f"Backtest worker loop error: {e}")
            self.wake.clear()
            try:
                await asyncio.wait_for(self.wake.wait(), timeout=POLL_SECONDS)
            except asyncio.TimeoutError:
                pass


if __name__ == "__main__":
    try:
        asyncio.run(BacktestWorker().run())
    except KeyboardInterrupt:
        logger.info("Backtest worker stopped.")
