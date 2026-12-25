"""
Anomaly scanner: collects a snapshot of the system (ledger, open orders,
exchange state, heartbeats, risk settings), runs the rules in
anomaly_checks.py and tracks the results in the anomalies table.

Runs on a schedule from monitor_loop.py and on demand from the dashboard
(POST /api/anomalies/scan). A Postgres advisory lock keeps the two from
scanning at the same time.
"""
import json
import re
import time
from datetime import date, timedelta
from typing import Dict, Optional

from sqlalchemy import text

from core.logging import setup_logger, notify
from core.time_utils import utcnow, trading_day
from core.config.settings import settings
from database.connection import AsyncSessionLocal, engine
from database.repository import TradingRepository
from monitoring.anomaly_checks import CHECKS, ScanContext, STALL_HOURS, run_checks

logger = setup_logger("AnomalyScanner")

_LOCK_KEY = 72_310_001                     # arbitrary, unique to the scanner
DEFAULT_INTERVAL_MINUTES = 15.0
MIN_INTERVAL_MINUTES = 1.0
MAX_INTERVAL_MINUTES = 1440.0
RUNNING_TIMEOUT = timedelta(minutes=10)    # a "running" scan older than this was interrupted
KEEP_SCANS = 500
KEEP_RESOLVED_DAYS = 30
_EXIT_ID = re.compile(r"^NXS_EXIT_(\d+)_")
_SEVERITY_RANK = {"critical": 0, "warning": 1, "info": 2}


async def get_settings(session) -> Dict:
    rows = dict((await session.execute(text(
        "SELECT key, value FROM system_settings WHERE key IN ('anomaly_scan_interval_minutes', 'anomaly_scan_enabled')"
    ))).fetchall())
    return {
        "interval_minutes": float(rows.get("anomaly_scan_interval_minutes", DEFAULT_INTERVAL_MINUTES)),
        "enabled": bool(rows.get("anomaly_scan_enabled", 1.0)),
    }


async def save_settings(session, interval_minutes: float, enabled: bool) -> Dict:
    interval = min(MAX_INTERVAL_MINUTES, max(MIN_INTERVAL_MINUTES, float(interval_minutes)))
    for key, value in (("anomaly_scan_interval_minutes", interval), ("anomaly_scan_enabled", 1.0 if enabled else 0.0)):
        await session.execute(text("""
            INSERT INTO system_settings (key, value) VALUES (:key, :value)
            ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value
        """), {"key": key, "value": value})
    await session.commit()
    return {"interval_minutes": interval, "enabled": enabled}


async def last_scan_started_at(session):
    return (await session.execute(text("SELECT MAX(started_at) FROM anomaly_scans"))).scalar()


async def is_due(session) -> bool:
    cfg = await get_settings(session)
    if not cfg["enabled"]:
        return False
    last = await last_scan_started_at(session)
    return last is None or utcnow() - last >= timedelta(minutes=cfg["interval_minutes"])


def _enum(v):
    return v.value if hasattr(v, "value") else v


async def collect_context(session, rest_client) -> ScanContext:
    now = utcnow()
    live = settings.TRADING_MODE == "live" and rest_client is not None
    ctx = ScanContext(now=now, live_mode=live)

    rows = (await session.execute(text("""
        SELECT p.id, p.bot_id, p.symbol, p.side, p.size, p.avg_entry_price, p.take_profit_price,
               p.stop_loss_price, p.opened_at, COALESCE(bc.stop_loss_enabled, TRUE) AS stop_loss_enabled,
               COALESCE(bc.leverage, 5.0) AS leverage,
               lp.price AS live_price, lp.updated_at AS live_at,
               (SELECT close FROM candlesticks c WHERE c.symbol = p.symbol ORDER BY timestamp DESC LIMIT 1) AS candle_close,
               (SELECT timestamp FROM candlesticks c WHERE c.symbol = p.symbol ORDER BY timestamp DESC LIMIT 1) AS candle_at
        FROM positions p
        LEFT JOIN bot_configs bc ON bc.bot_id = p.bot_id
        LEFT JOIN live_prices lp ON lp.symbol = p.symbol
        WHERE p.status = 'OPEN'
    """))).mappings().fetchall()
    for r in rows:
        fresh_live = r["live_price"] is not None and r["live_at"] and (now - r["live_at"]).total_seconds() < 60
        mark = float(r["live_price"]) if fresh_live else (float(r["candle_close"]) if r["candle_close"] is not None else None)
        ctx.positions.append({
            "id": r["id"], "bot_id": r["bot_id"], "symbol": r["symbol"], "side": _enum(r["side"]),
            "size": float(r["size"]), "entry": float(r["avg_entry_price"]),
            "take_profit": r["take_profit_price"], "stop_loss": r["stop_loss_price"],
            "opened_at": r["opened_at"], "stop_loss_enabled": bool(r["stop_loss_enabled"]),
            "leverage": float(r["leverage"] or 5.0), "mark": mark,
            "candle_age_s": (now - r["candle_at"]).total_seconds() if r["candle_at"] else None,
        })
    ctx.margin_used = sum(p["size"] * (p["mark"] or p["entry"]) / (p["leverage"] or 1.0) for p in ctx.positions)

    for r in (await session.execute(text("""
        SELECT id, client_order_id, symbol, position_id, status, order_type, leg, created_at,
               exchange_order_id, review_reason
        FROM order_executions WHERE status IN ('PENDING_NEW', 'NEW', 'PARTIALLY_FILLED')
    """))).mappings().fetchall():
        ctx.open_orders.append({**dict(r), "status": _enum(r["status"]), "order_type": _enum(r["order_type"])})

    hour_ago, day_ago = now - timedelta(hours=1), now - timedelta(hours=24)
    # Failed exit attempts only (rejected or expired): a growing limit entry
    # resizes its take-profit by place-then-cancel, leaving a run of
    # successfully replaced (cancelled) orders that isn't a retry storm --
    # 4 Oct 2026, a position whose entry filled in ~40 pieces had 11.
    ctx.exit_orders_last_hour = dict((await session.execute(text("""
        SELECT o.position_id, COUNT(*) FROM order_executions o
        JOIN positions p ON p.id = o.position_id AND p.status = 'OPEN'
        WHERE o.client_order_id LIKE 'NXS\\_EXIT\\_%' AND o.created_at >= :since
          AND CAST(o.status AS TEXT) IN ('REJECTED', 'EXPIRED')
        GROUP BY o.position_id
    """), {"since": hour_ago})).fetchall())
    ctx.failed_orders_last_hour = {str(_enum(k)): v for k, v in (await session.execute(text("""
        SELECT status, COUNT(*) FROM order_executions
        WHERE status IN ('REJECTED', 'EXPIRED') AND updated_at >= :since GROUP BY status
    """), {"since": hour_ago})).fetchall()}
    ctx.last_failed_order_at = (await session.execute(text(
        "SELECT MAX(updated_at) FROM order_executions WHERE status IN ('REJECTED', 'EXPIRED')"
    ))).scalar()
    ctx.fills_24h = [
        {"id": r["id"], "symbol": r["symbol"], "side": _enum(r["side"]),
         "expected": float(r["price"] or 0), "fill_price": float(r["avg_fill_price"] or 0)}
        for r in (await session.execute(text("""
            SELECT id, symbol, side, price, avg_fill_price FROM order_executions
            WHERE status = 'FILLED' AND filled_quantity > 0 AND updated_at >= :since
              AND client_order_id NOT LIKE '%\\_RECOVERED'
        """), {"since": day_ago})).mappings().fetchall()
    ]
    ctx.closed_24h = [
        {"symbol": r[0], "net_pnl": float(r[1])}
        for r in (await session.execute(text("""
            SELECT symbol, realized_pnl - commission_paid FROM positions
            WHERE status = 'CLOSED' AND closed_at >= :since
        """), {"since": day_ago})).fetchall()
    ]
    ctx.entries_last_hours = (await session.execute(text(
        "SELECT COUNT(*) FROM positions WHERE opened_at >= :since"
    ), {"since": now - timedelta(hours=STALL_HOURS)})).scalar() or 0
    ctx.running_bots = (await session.execute(text(
        "SELECT COUNT(*) FROM bots b JOIN bot_status s ON s.bot_id = b.id WHERE LOWER(s.status) = 'running'"
    ))).scalar() or 0

    ctx.bots = [dict(r) for r in (await session.execute(text("""
        SELECT b.id, b.symbol, b.created_at, s.status
        FROM bots b LEFT JOIN bot_status s ON s.bot_id = b.id
    """))).mappings().fetchall()]

    heartbeat_rows = (await session.execute(text(
        "SELECT process_name, updated_at, started_at, instance_id FROM process_heartbeats"
    ))).mappings().fetchall()
    ctx.heartbeats = {r["process_name"]: (now - r["updated_at"]).total_seconds() for r in heartbeat_rows}
    engine_hb = next((r for r in heartbeat_rows if r["process_name"] == "trading_engine"), None)
    if engine_hb is not None:
        ctx.engine_instance = engine_hb["instance_id"]
        ctx.engine_uptime_s = (now - engine_hb["started_at"]).total_seconds()
    ctx.engine_roster = [dict(r) for r in (await session.execute(text(
        "SELECT bot_id, symbol, instance_id, loaded_at, warmed, reported_at FROM engine_bots"
    ))).mappings().fetchall()]
    latest_tick = (await session.execute(text("SELECT MAX(updated_at) FROM live_prices"))).scalar()
    ctx.market_data_age_s = (now - latest_tick).total_seconds() if latest_tick else None
    flags = dict((await session.execute(text("SELECT key, value FROM system_flags"))).fetchall())
    ctx.kill_switch = bool(flags.get("kill_switch_active", False))
    ctx.shorts_allowed = bool(flags.get("allow_short_positions", True))
    limits = dict((await session.execute(text("SELECT key, value FROM system_settings"))).fetchall())
    ctx.limits = {
        "max_concurrent_positions": float(limits.get("max_concurrent_positions", settings.MAX_CONCURRENT_POSITIONS)),
        "max_aggregate_notional_pct": float(limits.get("max_aggregate_notional_pct", settings.MAX_AGGREGATE_NOTIONAL_PCT)),
        "max_daily_drawdown_pct": float(limits.get("max_daily_drawdown_pct", settings.MAX_DAILY_DRAWDOWN_PCT)),
    }
    # Same day key get_or_create_daily_baseline uses -- read only, never create.
    ctx.baseline = (await session.execute(text(
        "SELECT starting_equity FROM daily_equity_snapshots WHERE trading_day = :d"
    ), {"d": trading_day()})).scalar()

    if live:
        try:
            ctx.equity = await rest_client.get_total_margin_balance_usd()
            ctx.broker_positions = {
                p["symbol"]: float(p.get("positionAmt", 0) or 0)
                for p in await rest_client.get_positions() if float(p.get("positionAmt", 0) or 0) != 0
            }
            ctx.broker_orders = [
                {"client_order_id": o.get("clientOrderId") or "", "symbol": o.get("symbol"),
                 "type": o.get("type"), "order_id": o.get("orderId")}
                for o in await rest_client.get_open_orders()
            ]
            ctx.broker_ok = True
        except Exception as e:
            ctx.broker_ok, ctx.broker_error = False, str(e)[:300]
        if ctx.broker_ok:
            # The ledger again, now -- see ScanContext.ledger_after.
            qty: Dict[str, float] = {}
            for symbol, side, size in (await session.execute(text(
                "SELECT symbol, side, size FROM positions WHERE status = 'OPEN'"
            ))).fetchall():
                qty[symbol] = qty.get(symbol, 0.0) + (float(size) if _enum(side) == "LONG" else -float(size))
            open_ids = {r[0] for r in (await session.execute(text(
                "SELECT client_order_id FROM order_executions WHERE status IN ('PENDING_NEW', 'NEW', 'PARTIALLY_FILLED')"
            ))).fetchall()}
            ctx.ledger_after = {"position_qty": qty, "open_order_ids": open_ids}
    if ctx.equity is None:
        ctx.equity = await TradingRepository(session).get_current_equity(settings.INITIAL_PAPER_BALANCE)

    pids = {int(m.group(1)) for o in ctx.broker_orders if (m := _EXIT_ID.match(o["client_order_id"]))}
    if pids:
        ctx.position_status_by_id = {
            pid: str(_enum(status)) for pid, status in (await session.execute(text(
                "SELECT id, status FROM positions WHERE id = ANY(:ids)"
            ), {"ids": list(pids)})).fetchall()
        }
    return ctx


async def _persist(session, scan_id: int, findings, ran, failed, skipped) -> Dict:
    """Upserts findings by fingerprint and auto-resolves open anomalies whose
    check ran cleanly this scan but no longer reports them."""
    now = utcnow()
    active = {r["fingerprint"]: r for r in (await session.execute(text(
        "SELECT id, fingerprint, status FROM anomalies WHERE status IN ('open', 'acknowledged')"
    ))).mappings().fetchall()}
    seen, new = set(), []
    for f in findings:
        if f.fingerprint in seen:
            continue
        seen.add(f.fingerprint)
        params = {
            "fp": f.fingerprint, "key": f.check_key, "cat": f.category, "sev": f.severity,
            "comp": f.component[:120], "title": f.title[:200], "detail": f.detail, "rec": f.recommendation,
            "data": _json(f.data), "now": now, "scan": scan_id,
        }
        if f.fingerprint in active:
            await session.execute(text("""
                UPDATE anomalies SET severity = :sev, component = :comp, title = :title, detail = :detail,
                       recommendation = :rec, data = CAST(:data AS JSON), last_seen_at = :now,
                       occurrences = occurrences + 1, last_scan_id = :scan
                WHERE id = :id
            """), {**params, "id": active[f.fingerprint]["id"]})
        else:
            await session.execute(text("""
                INSERT INTO anomalies (fingerprint, check_key, category, severity, component, title, detail,
                                       recommendation, data, status, first_seen_at, last_seen_at, occurrences, last_scan_id)
                VALUES (:fp, :key, :cat, :sev, :comp, :title, :detail, :rec, CAST(:data AS JSON), 'open',
                        :now, :now, 1, :scan)
            """), params)
            new.append(f)

    clean = set(ran)
    to_resolve = [
        row["id"] for fp, row in active.items()
        if fp not in seen and fp.split(":", 1)[0] in clean
    ]
    if to_resolve:
        await session.execute(text(
            "UPDATE anomalies SET status = 'resolved', resolved_at = :now WHERE id = ANY(:ids)"
        ), {"now": now, "ids": to_resolve})

    # Retention: recent scan history and a month of resolved anomalies.
    await session.execute(text("""
        DELETE FROM anomaly_scans WHERE id NOT IN (SELECT id FROM anomaly_scans ORDER BY started_at DESC LIMIT :keep)
    """), {"keep": KEEP_SCANS})
    await session.execute(text(
        "DELETE FROM anomalies WHERE status = 'resolved' AND resolved_at < :cutoff"
    ), {"cutoff": now - timedelta(days=KEEP_RESOLVED_DAYS)})
    await session.commit()
    return {"new": new, "resolved": len(to_resolve)}


def _json(data) -> str:
    return json.dumps(data, default=str)


async def run_scan(trigger: str, rest_client=None) -> Optional[Dict]:
    """
    Runs one scan and returns its summary, or None if another scan already
    holds the lock. Never raises: a failure is recorded on the scan row.
    """
    async with engine.connect() as lock_conn:
        got = (await lock_conn.execute(text("SELECT pg_try_advisory_lock(:k)"), {"k": _LOCK_KEY})).scalar()
        await lock_conn.commit()
        if not got:
            return None
        try:
            return await _run_locked(trigger, rest_client)
        finally:
            await lock_conn.execute(text("SELECT pg_advisory_unlock(:k)"), {"k": _LOCK_KEY})
            await lock_conn.commit()


async def _run_locked(trigger: str, rest_client) -> Dict:
    started = time.monotonic()
    async with AsyncSessionLocal() as session:
        # A scan left "running" by a killed process never finished.
        await session.execute(text("""
            UPDATE anomaly_scans SET status = 'failed', error = 'interrupted', finished_at = :now
            WHERE status = 'running' AND started_at < :cutoff
        """), {"now": utcnow(), "cutoff": utcnow() - RUNNING_TIMEOUT})
        scan_id = (await session.execute(text("""
            INSERT INTO anomaly_scans (trigger, status, started_at) VALUES (:t, 'running', :now) RETURNING id
        """), {"t": trigger, "now": utcnow()})).scalar()
        await session.commit()

    try:
        async with AsyncSessionLocal() as session:
            ctx = await collect_context(session, rest_client)
            findings, ran, failed, skipped = run_checks(ctx)
            outcome = await _persist(session, scan_id, findings, ran, failed, skipped)

        counts = {s: sum(1 for f in findings if f.severity == s) for s in ("critical", "warning", "info")}
        summary = {
            "scan_id": scan_id, "trigger": trigger, "status": "completed",
            "duration_ms": int((time.monotonic() - started) * 1000),
            "checks_run": len(ran), "checks_failed": len(failed), "checks_skipped": skipped,
            "findings": len(findings), **counts,
            "new_findings": len(outcome["new"]), "resolved": outcome["resolved"],
        }
        async with AsyncSessionLocal() as session:
            await session.execute(text("""
                UPDATE anomaly_scans SET status = 'completed', finished_at = :now, duration_ms = :dur,
                       checks_run = :ran, checks_failed = :failed, findings = :n, critical = :c, warning = :w,
                       info = :i, new_findings = :new, resolved = :res,
                       error = :err
                WHERE id = :id
            """), {
                "now": utcnow(), "dur": summary["duration_ms"], "ran": len(ran), "failed": len(failed),
                "n": len(findings), "c": counts["critical"], "w": counts["warning"], "i": counts["info"],
                "new": summary["new_findings"], "res": outcome["resolved"], "id": scan_id,
                "err": (f"skipped exchange checks: {ctx.broker_error}" if ctx.broker_ok is False else
                        (f"checks failed: {', '.join(failed)}" if failed else None)),
            })
            await session.commit()

        for f in sorted(outcome["new"], key=lambda f: _SEVERITY_RANK[f.severity]):
            if f.severity != "info":
                notify("CRITICAL" if f.severity == "critical" else "WARNING",
                       f"Anomaly detected: {f.title} — {f.component}")
        logger.info(
            f"[ANOMALY SCAN] #{scan_id} ({trigger}) {len(findings)} finding(s): {counts['critical']} critical, "
            f"{counts['warning']} warning, {counts['info']} info; {summary['new_findings']} new, "
            f"{outcome['resolved']} resolved, {summary['duration_ms']} ms."
        )
        return summary
    except Exception as e:
        logger.error(f"Anomaly scan #{scan_id} failed: {e}")
        async with AsyncSessionLocal() as session:
            await session.execute(text("""
                UPDATE anomaly_scans SET status = 'failed', finished_at = :now, duration_ms = :dur, error = :err
                WHERE id = :id
            """), {"now": utcnow(), "dur": int((time.monotonic() - started) * 1000), "err": str(e)[:500], "id": scan_id})
            await session.commit()
        return {"scan_id": scan_id, "trigger": trigger, "status": "failed", "error": str(e)}


CHECK_COUNT = len(CHECKS)
