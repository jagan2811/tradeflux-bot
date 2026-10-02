"""
Background loops can't die unnoticed (#23 in SAFETY_AUDIT_2026-10-02_REVISED.md).
Each was a bare asyncio.create_task: one that crashed or returned just stopped,
with nothing logged, alerted or shown. TaskSupervisor restarts it with back-off,
alerts (rate-limited), and reports it as down meanwhile.
"""
import asyncio

import pytest

import core.task_supervisor as task_supervisor
from apps.worker.trading_engine import TradingEngine
from core.healthchecks import engine_problem
from core.task_supervisor import TaskSupervisor


@pytest.fixture
def alerts(monkeypatch):
    titles = []

    async def capture(title, message, level="critical"):
        titles.append(title)

    monkeypatch.setattr(task_supervisor, "send_alert", capture)
    monkeypatch.setattr(task_supervisor, "RESTART_FIRST_SECONDS", 0.01)
    return titles


async def _until(condition, timeout=2.0):
    deadline = asyncio.get_running_loop().time() + timeout
    while not condition():
        assert asyncio.get_running_loop().time() < deadline, "timed out"
        await asyncio.sleep(0.005)


def _loop_that(fails_times, ends_by="raise"):
    """A loop that ends `fails_times` times (raising, or returning), then runs until cancelled."""
    runs = []

    async def loop():
        runs.append(1)
        if len(runs) <= fails_times:
            if ends_by == "raise":
                raise RuntimeError("boom")
            return
        await asyncio.Event().wait()

    return loop, runs


async def test_a_crashed_loop_is_reported_alerted_and_restarted(alerts):
    supervisor = TaskSupervisor("test_engine", lambda: True)
    loop, runs = _loop_that(fails_times=1)
    supervisor.start("reconcile", loop)

    await _until(lambda: supervisor.down())
    assert supervisor.down()[0].startswith("reconcile (crashed: RuntimeError: boom; restarting in")
    await _until(lambda: len(runs) == 2 and not supervisor.down())
    assert alerts == ["Background loop 'reconcile' stopped -- restarting"]
    supervisor.task("reconcile").cancel()


async def test_a_loop_that_returns_is_restarted_too(alerts):
    supervisor = TaskSupervisor("test_engine", lambda: True)
    loop, runs = _loop_that(fails_times=1, ends_by="return")
    supervisor.start("guard", loop)
    await _until(lambda: len(runs) == 2)
    assert "stopped" in "".join(alerts)
    supervisor.task("guard").cancel()


async def test_repeated_failures_back_off_and_alert_once(alerts):
    supervisor = TaskSupervisor("test_engine", lambda: True)
    loop, runs = _loop_that(fails_times=3)
    supervisor.start("poll", loop)
    await _until(lambda: len(runs) == 4, timeout=3.0)
    assert supervisor._failures["poll"] == 3, "the back-off doubles: 0.01, 0.02, 0.04 s"
    assert len(alerts) == 1, "at most one alert per loop every 10 minutes"
    supervisor.task("poll").cancel()


async def test_loops_ending_at_shutdown_are_left_alone(alerts):
    running = {"value": True}
    supervisor = TaskSupervisor("test_engine", lambda: running["value"])
    loop, runs = _loop_that(fails_times=1, ends_by="return")
    running["value"] = False                         # the engine is stopping
    supervisor.start("poll", loop)
    await asyncio.sleep(0.05)
    assert runs == [1] and alerts == [] and supervisor.down() == []


# --- Where a down loop shows ------------------------------------------------------------------

def test_the_healthcheck_reports_down_loops():
    assert engine_problem(uptime=999, candle_age=1, reconcile_age=1, loops_down="reconcile (crashed)") == \
        "background loops down: reconcile (crashed)"
    assert engine_problem(uptime=999, candle_age=1, reconcile_age=1) is None


async def test_the_dashboard_lists_down_loops(alerts):
    engine = TradingEngine.__new__(TradingEngine)
    engine._loops = TaskSupervisor("trading_engine", lambda: True)
    assert engine._loop_problems() == []
    loop, _ = _loop_that(fails_times=5)
    engine._loops.start("broker_reconciliation", loop)
    await _until(lambda: engine._loops.down())
    [problem] = engine._loop_problems()
    assert problem["key"] == "loops_down" and "broker_reconciliation" in problem["text"]
    for task in [engine._loops.task("broker_reconciliation"), *engine._loops._helpers]:
        task.cancel()
