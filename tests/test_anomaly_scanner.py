"""
The scanner's tracking of anomalies across scans, against the real Postgres
(see tests/conftest.py). Uses a check key no real check has, and only lists
that key as "ran", so real anomalies in the shared database are untouched.
"""
from sqlalchemy import text

from monitoring.anomaly_checks import Finding
from monitoring.anomaly_scanner import _persist

KEY = "zz_test_check"


def finding(subject="a", severity="warning"):
    return Finding(KEY, f"{KEY}:{subject}", "system", severity, "Test component", "Test title",
                   "Test detail", "Test recommendation", {"n": 1})


async def _rows(session):
    return {r["fingerprint"]: r for r in (await session.execute(text(
        "SELECT fingerprint, status, occurrences, severity FROM anomalies WHERE check_key = :k"
    ), {"k": KEY})).mappings().fetchall()}


async def test_findings_are_tracked_across_scans_and_resolve_when_gone(db_session):
    try:
        out = await _persist(db_session, 1, [finding("a"), finding("b")], [KEY], [], [])
        assert len(out["new"]) == 2 and out["resolved"] == 0

        # Seen again (and escalated): same row, one more occurrence, no new finding.
        out = await _persist(db_session, 2, [finding("a", "critical")], [KEY], [], [])
        rows = await _rows(db_session)
        assert out["new"] == [] and out["resolved"] == 1
        assert rows[f"{KEY}:a"]["occurrences"] == 2 and rows[f"{KEY}:a"]["severity"] == "critical"
        assert rows[f"{KEY}:b"]["status"] == "resolved"

        # A check that failed (or was skipped) this scan resolves nothing.
        out = await _persist(db_session, 3, [], [], [KEY], [])
        assert out["resolved"] == 0 and (await _rows(db_session))[f"{KEY}:a"]["status"] == "open"

        # Once resolved, a re-detection opens a fresh entry.
        await _persist(db_session, 4, [], [KEY], [], [])
        out = await _persist(db_session, 5, [finding("a")], [KEY], [], [])
        assert len(out["new"]) == 1
    finally:
        await db_session.execute(text("DELETE FROM anomalies WHERE check_key = :k"), {"k": KEY})
        await db_session.commit()
