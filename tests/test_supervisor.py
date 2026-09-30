"""
scripts/supervisor.py: a process that exits is restarted after a growing
back-off, an unexpected exit is alerted once per crash streak, and an exit
the dashboard's "Restart all" asked for is restarted straight away without
an alert. Uses a throwaway child that exits immediately.
"""
import sys
import time

import pytest

import scripts.supervisor as supervisor


@pytest.fixture
def sup(tmp_path, monkeypatch):
    alerts = []
    monkeypatch.setattr(supervisor, "LOG_DIR", tmp_path)
    monkeypatch.setattr(supervisor, "_alert", lambda title, message: alerts.append(title))

    async def no_db(process_name, pid):
        pass

    monkeypatch.setattr(supervisor, "_clear_heartbeat", no_db)
    return SimpleSup(supervisor._kill_on_close_job(), alerts, tmp_path)


class SimpleSup:
    def __init__(self, job, alerts, log_dir):
        self.job, self.alerts, self.log_dir = job, alerts, log_dir


def _run_until_exit(child, job, timeout=10.0):
    child.check(job)                       # starts it
    deadline = time.monotonic() + timeout
    while child.proc is not None and time.monotonic() < deadline:
        time.sleep(0.05)
        child.check(job)                   # notices the exit


def test_a_crashed_process_is_restarted_with_a_growing_backoff(sup):
    child = supervisor.Child("zz_test_child", [sys.executable, "-c", "raise SystemExit(3)"])

    _run_until_exit(child, sup.job)
    first_wait = child.next_start - time.monotonic()
    assert child.proc is None and child.failures == 1
    assert 3 < first_wait <= supervisor.BACKOFF_START_SECONDS
    assert sup.alerts == ["'zz_test_child' stopped -- restarting"]

    child.next_start = 0                   # skip the wait
    _run_until_exit(child, sup.job)
    assert child.failures == 2
    assert child.next_start - time.monotonic() > supervisor.BACKOFF_START_SECONDS   # doubled
    assert len(sup.alerts) == 1, "one alert per crash streak, not one per restart"
    assert "exited with code 3" in (sup.log_dir / "supervisor.log").read_text()


def test_a_requested_restart_comes_straight_back_without_an_alert(sup):
    (sup.log_dir / ".restart_requested").write_text("now")
    child = supervisor.Child("zz_test_child", [sys.executable, "-c", "raise SystemExit(0)"])

    _run_until_exit(child, sup.job)

    assert sup.alerts == []
    assert child.failures == 0
    assert child.next_start - time.monotonic() <= 1
