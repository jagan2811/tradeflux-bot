"""
An emergency request the trading engine isn't carrying out is alerted (#6 in
SAFETY_AUDIT_2026-10-02_REVISED.md). Only the engine can stop trading or close
positions; the monitor and the API only write requests. With the engine down
or hung, a close-all after a loss-limit breach sat "requested" and nobody was
told.
"""
from datetime import timedelta

import httpx
import pytest
from sqlalchemy import text

import apps.worker.monitor_loop as monitor_loop
from apps.worker.monitor_loop import SystemMonitor
from core.time_utils import utcnow
from risk import emergency_events
from risk.emergency_events import request_problem


def _event(status="requested", action="close_all", age=20, acknowledged_age=None, event_id=7):
    """A request `age` seconds old as of now (the real clock, which the monitor reads)."""
    now = utcnow()
    return {
        "id": event_id, "action": action, "source": "drawdown_monitor", "status": status,
        "created_at": now - timedelta(seconds=age),
        "acknowledged_at": now - timedelta(seconds=acknowledged_age) if acknowledged_age is not None else None,
    }


# --- The rule ---------------------------------------------------------------------------------

def test_a_request_picked_up_promptly_needs_no_one():
    assert request_problem(_event(age=10), utcnow()) is None
    assert request_problem(_event(status="in_progress", age=120, acknowledged_age=100), utcnow()) is None
    assert request_problem(_event(status="completed", age=9999), utcnow()) is None


def test_an_unacknowledged_close_all_says_nothing_is_being_closed():
    kind, message = request_problem(_event(age=20), utcnow())
    assert kind == "unacknowledged"
    assert "close-all request #7 (from drawdown_monitor) hasn't been picked up" in message
    assert "close positions on Binance yourself" in message


@pytest.mark.parametrize("action, words", [("halt", "entry orders aren't being cancelled"), ("resume", "Entries stay blocked")])
def test_each_action_says_what_is_not_happening(action, words):
    assert words in request_problem(_event(action=action, age=20), utcnow())[1]


def test_a_request_running_too_long_is_stuck():
    kind, message = request_problem(_event(status="in_progress", age=420, acknowledged_age=400), utcnow())
    assert kind == "stuck" and "running for 7 min" in message


# --- The monitor ------------------------------------------------------------------------------

@pytest.fixture
def watch(monkeypatch):
    events, alerts = [], []

    async def open_events(_session):
        return list(events)

    async def capture(title, message, level="critical"):
        alerts.append(title)

    monkeypatch.setattr(emergency_events, "open_events", open_events)
    monkeypatch.setattr(monitor_loop, "send_alert", capture)
    return SystemMonitor(), events, alerts


async def test_the_monitor_alerts_once_reminds_and_says_when_it_moves(watch):
    monitor, events, alerts = watch
    events.append(_event(age=20))

    await monitor._check_emergency_requests()
    await monitor._check_emergency_requests()
    assert alerts == ["Emergency request not picked up"], "once, not every 5 s"

    kind, last = monitor._emergency_alerts[7]
    monitor._emergency_alerts[7] = (kind, last - monitor.EMERGENCY_REMIND_SECONDS)
    await monitor._check_emergency_requests()
    assert alerts[-1] == "Emergency request not picked up" and len(alerts) == 2, "a reminder"

    events[0] = _event(status="in_progress", age=420, acknowledged_age=400)
    await monitor._check_emergency_requests()
    assert alerts[-1] == "Emergency request stuck"

    events.clear()
    await monitor._check_emergency_requests()
    assert alerts[-1] == "Emergency request #7 moving again" and monitor._emergency_alerts == {}


async def test_a_request_handled_in_time_is_never_alerted(watch):
    monitor, events, alerts = watch
    events.append(_event(age=3))
    await monitor._check_emergency_requests()
    events.clear()
    await monitor._check_emergency_requests()
    assert alerts == []


# --- The dashboard's health list --------------------------------------------------------------

async def test_health_lists_an_unacknowledged_request(db_session):
    from apps.api.api_server import app
    event_id = (await db_session.execute(text("""
        INSERT INTO emergency_events (created_at, action, source, status, steps)
        VALUES (:at, 'close_all', 'drawdown_monitor', 'requested', CAST('[]' AS JSONB)) RETURNING id
    """), {"at": utcnow() - timedelta(seconds=60)})).scalar()
    await db_session.commit()
    try:
        transport = httpx.ASGITransport(app=app, client=("127.0.0.1", 50000))
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            problems = (await client.get("/api/health")).json()["problems"]
        found = [p for p in problems if p["key"] == "emergency_unacknowledged"]
        assert found and f"request #{event_id}" in found[0]["text"]
    finally:
        await db_session.execute(text("DELETE FROM emergency_events WHERE id = :id"), {"id": event_id})
        await db_session.commit()
