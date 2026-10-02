"""
The emergency request log (emergency_events), shared by the three processes:

- the API and the drawdown monitor call request_action() to ask for a halt,
  a close-all or a resume;
- the trading engine picks requests up (it LISTENs on CHANNEL and also polls),
  carries them out with EmergencyKillSwitch, and records each step's outcome
  with update_event();
- the dashboard reads latest_event() for the halted banner.

system_flags.kill_switch_active is written in the same transaction as the
request, so "entries blocked" is true in the database the instant the request
commits -- OrderManager checks that flag right before sending any entry, even
if the engine hasn't processed the request yet (or is offline).
"""
import json
from datetime import datetime
from typing import Dict, List, Optional, Tuple

from sqlalchemy import text

from core.time_utils import utcnow

CHANNEL = "emergency"
HALT, CLOSE_ALL, RESUME = "halt", "close_all", "resume"
ACTIONS = (HALT, CLOSE_ALL, RESUME)
OPEN_STATUSES = ("requested", "in_progress")

# Only the trading engine carries requests out, so one it never picks up --
# the engine down or hung -- would otherwise go unnoticed while a loss limit
# is breached (#6 in SAFETY_AUDIT_2026-10-02_REVISED.md). The engine's LISTEN
# wakes it within milliseconds and its poll within 5 s; a close-all gives up
# after about 3 minutes of retries.
UNACKNOWLEDGED_AFTER_SECONDS = 15
STUCK_AFTER_SECONDS = 300

_LABELS = {HALT: "stop", CLOSE_ALL: "close-all", RESUME: "resume"}
_WHILE_UNPICKED = {
    HALT: "New entries are still blocked by the database flag, but unfilled entry orders aren't being cancelled.",
    CLOSE_ALL: "Nothing is being closed. If this is a loss-limit breach, close positions on Binance yourself.",
    RESUME: "Entries stay blocked until it's picked up.",
}


def request_problem(event: dict, now: datetime) -> Optional[Tuple[str, str]]:
    """
    (kind, message) when an open request needs a human -- "unacknowledged":
    the engine hasn't picked it up within UNACKNOWLEDGED_AFTER_SECONDS;
    "stuck": picked up but still running after STUCK_AFTER_SECONDS -- else
    None. Used by the monitor's alerts and the dashboard's health list.
    """
    label = _LABELS.get(event["action"], event["action"])
    if event["status"] == "requested":
        age = (now - event["created_at"]).total_seconds()
        if age < UNACKNOWLEDGED_AFTER_SECONDS:
            return None
        return "unacknowledged", (
            f"Emergency {label} request #{event['id']} (from {event['source']}) hasn't been picked up by the "
            f"trading engine after {age:.0f}s -- it may be down or hung. {_WHILE_UNPICKED.get(event['action'], '')}"
        ).strip()
    if event["status"] == "in_progress":
        started = event.get("acknowledged_at") or event["created_at"]
        age = (now - started).total_seconds()
        if age < STUCK_AFTER_SECONDS:
            return None
        return "stuck", (
            f"Emergency {label} request #{event['id']} has been running for {age / 60:.0f} min without finishing. "
            f"Check the trading engine's log and your positions on Binance."
        )
    return None


def step(key: str, state: str, text_: str) -> Dict[str, str]:
    """One line of the banner: state is ok | warn | fail | running."""
    return {"key": key, "state": state, "text": text_}


async def request_action(session, action: str, source: str) -> int:
    """
    Records the request, sets or clears the entry block and notifies the
    engine, all in one commit. Raises on any database error -- callers must
    report that to the user rather than claim the stop is active.
    """
    if action not in ACTIONS:
        raise ValueError(f"Unknown emergency action {action!r}")
    await session.execute(text("""
        INSERT INTO system_flags (key, value) VALUES ('kill_switch_active', :active)
        ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value
    """), {"active": action != RESUME})
    event_id = (await session.execute(text("""
        INSERT INTO emergency_events (created_at, action, source, status, steps)
        VALUES (:now, :action, :source, 'requested', CAST('[]' AS JSONB))
        RETURNING id
    """), {"now": utcnow(), "action": action, "source": source})).scalar()
    # Delivered when this transaction commits, never before.
    await session.execute(text("SELECT pg_notify(:channel, :payload)"), {"channel": CHANNEL, "payload": str(event_id)})
    await session.commit()
    return event_id


async def kill_switch_flag(session) -> bool:
    row = (await session.execute(text("SELECT value FROM system_flags WHERE key = 'kill_switch_active'"))).fetchone()
    return bool(row and row[0])


async def open_events(session) -> List[dict]:
    """Requests the engine still has to carry out (or finish, after a restart), oldest first."""
    rows = (await session.execute(text("""
        SELECT * FROM emergency_events WHERE status IN ('requested', 'in_progress') ORDER BY id
    """))).mappings().fetchall()
    return [dict(r) for r in rows]


async def update_event(session, event_id: int, **fields) -> None:
    if "steps" in fields:
        fields["steps"] = json.dumps(fields["steps"])
    assignments = ", ".join(
        f"{k} = CAST(:{k} AS JSONB)" if k == "steps" else f"{k} = :{k}" for k in fields
    )
    await session.execute(text(f"UPDATE emergency_events SET {assignments} WHERE id = :id"), {**fields, "id": event_id})
    await session.commit()


async def latest_event(session) -> Optional[dict]:
    row = (await session.execute(text("SELECT * FROM emergency_events ORDER BY id DESC LIMIT 1"))).mappings().fetchone()
    return dict(row) if row else None


async def close_all_requested_since(session, since: datetime) -> bool:
    """True if a close-all has been requested since `since` and hasn't failed --
    the drawdown monitor asks once per breach, not every 5-second tick."""
    return bool((await session.execute(text("""
        SELECT 1 FROM emergency_events
        WHERE action = 'close_all' AND created_at >= :since AND status <> 'failed'
        LIMIT 1
    """), {"since": since})).scalar())
