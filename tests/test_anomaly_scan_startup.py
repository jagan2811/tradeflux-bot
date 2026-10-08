"""
The monitor's first scheduled anomaly scan waits ANOMALY_SCAN_STARTUP_DELAY_SECONDS:
started alongside the engine (a deploy), an immediate scan reported the engine
"not running" and prices "stale" before its first heartbeat -- 8 Oct 2026.
"""
import asyncio

import apps.worker.monitor_loop as monitor_loop
from apps.worker.monitor_loop import SystemMonitor


class _Session:
    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        return False


async def test_the_first_scan_waits_for_the_engine_to_start(monkeypatch):
    scans = []

    async def is_due(session):
        return True

    async def run_scan(trigger, rest_client=None):
        scans.append(trigger)

    monkeypatch.setattr(monitor_loop, "AsyncSessionLocal", _Session)
    monkeypatch.setattr(monitor_loop.anomaly_scanner, "is_due", is_due)
    monkeypatch.setattr(monitor_loop.anomaly_scanner, "run_scan", run_scan)
    monitor = SystemMonitor()
    monitor.is_running = True
    monitor.ANOMALY_SCAN_STARTUP_DELAY_SECONDS = 0.3
    monitor.ANOMALY_SCAN_POLL_SECONDS = 10

    task = asyncio.create_task(monitor._anomaly_scan_loop())
    await asyncio.sleep(0.1)
    assert scans == []                      # still waiting
    await asyncio.sleep(0.4)
    assert scans == ["scheduled"]           # then scans as usual
    monitor.is_running = False
    task.cancel()


def test_the_startup_delay_is_long_enough_for_a_first_heartbeat():
    assert SystemMonitor.ANOMALY_SCAN_STARTUP_DELAY_SECONDS >= 60
