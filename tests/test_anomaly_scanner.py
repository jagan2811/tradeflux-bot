"""
The scanner's tracking of anomalies across scans, against the test database
(see tests/conftest.py). Uses a check key no real check has, and only lists
that key as "ran", so no other anomaly rows are touched.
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


async def test_take_profit_resizes_are_not_a_retry_storm_but_rejections_are(db_session):
    # 4 Oct 2026: a limit entry that filled in ~40 pieces resized its
    # take-profit 10 times (place-then-cancel) and was flagged "Exit orders
    # re-placed repeatedly". Only failed (rejected/expired) exits count.
    from datetime import timedelta
    from core.models.enums import PositionSide, PositionStatus
    from core.time_utils import utcnow
    from database.models.position import Position
    from monitoring.anomaly_scanner import collect_context

    sym = "ZZSTORMTESTUSDT"

    async def wipe():
        await db_session.execute(text("DELETE FROM order_executions WHERE symbol = :s"), {"s": sym})
        await db_session.execute(text("DELETE FROM positions WHERE symbol = :s"), {"s": sym})
        await db_session.commit()

    await wipe()
    try:
        now = utcnow()
        p = Position(bot_id=990501, strategy_id="STORM_TEST", symbol=sym, side=PositionSide.LONG, size=1.0,
                     avg_entry_price=1.0, status=PositionStatus.OPEN, opened_at=now - timedelta(minutes=20))
        db_session.add(p)
        await db_session.flush()

        async def exit_order(n, status):
            cid = f"NXS_EXIT_{p.id}_TP" + (f"_R{n}" if n > 1 else "")
            await db_session.execute(text("""
                INSERT INTO order_executions (client_order_id, bot_id, strategy_id, symbol, side, order_type, status,
                                              price, quantity, filled_quantity, position_id, leg, created_at, updated_at)
                VALUES (:cid, 990501, 'STORM_TEST', :s, 'SELL', 'LIMIT', CAST(:st AS orderstatus), 1.1, :q, 0, :pid, 'TP',
                        :now, :now)
            """), {"cid": cid, "s": sym, "st": status, "q": float(n), "pid": p.id, "now": now - timedelta(minutes=5)})

        for n in range(1, 12):
            await exit_order(n, "CANCELED" if n < 11 else "NEW")       # ten resizes, the last one resting
        await db_session.commit()
        ctx = await collect_context(db_session, None)
        assert ctx.exit_orders_last_hour.get(p.id, 0) == 0

        for n in range(12, 22):
            await exit_order(n, "REJECTED")                            # a real storm
        await db_session.commit()
        ctx = await collect_context(db_session, None)
        assert ctx.exit_orders_last_hour.get(p.id) == 10
    finally:
        await wipe()
