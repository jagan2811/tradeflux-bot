"""
Signal Analytics: aggregates over the `signals` table
(database/models/signal.py) joined to order_executions for what happened
to each submitted signal.

A signal's status is derived at query time, never stored:
  skipped   the engine's own filters dropped it (low confidence, shorts off)
  blocked   OrderManager refused it before any order existed (risk limits...)
  executed  its entry order filled (any fill counts -- a partial fill still
            opened a position)
  failed    its entry order was rejected / expired / cancelled unfilled
  pending   its entry order is still working
Each signal row joins at most one order (client_order_id is unique on
order_executions), so retries and partial fills can't double count.
"""
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Dict, List, Optional

from sqlalchemy import text

STATUSES = ("executed", "skipped", "blocked", "failed", "pending")

_STATUS_SQL = """
    CASE
        WHEN s.decision = 'skipped' THEN 'skipped'
        WHEN s.decision = 'blocked' THEN 'blocked'
        WHEN o.id IS NULL THEN 'pending'
        WHEN COALESCE(o.filled_quantity, 0) > 0 OR CAST(o.status AS TEXT) = 'FILLED' THEN 'executed'
        WHEN CAST(o.status AS TEXT) IN ('REJECTED', 'EXPIRED', 'CANCELED') THEN 'failed'
        ELSE 'pending'
    END
"""

CONFIDENCE_BUCKETS = [(0.0, 0.5, "0–50%"), (0.5, 0.6, "50–60%"), (0.6, 0.7, "60–70%"),
                      (0.7, 0.8, "70–80%"), (0.8, 0.9, "80–90%"), (0.9, 1.0001, "90–100%")]


@dataclass
class SignalFilters:
    since: datetime
    until: datetime
    symbol: Optional[str] = None
    strategy: Optional[str] = None
    side: Optional[str] = None          # BUY / SELL
    conf_min: float = 0.0               # 0-1
    conf_max: float = 1.0
    status: Optional[str] = None        # one of STATUSES
    search: Optional[str] = None

    def cte(self) -> (str, Dict):
        """`sig` CTE: filtered signals with their derived status and trade."""
        where = ["s.created_at >= :since", "s.created_at < :until", "s.confidence >= :conf_min", "s.confidence <= :conf_max"]
        params: Dict = {"since": self.since, "until": self.until, "conf_min": self.conf_min, "conf_max": self.conf_max}
        if self.symbol:
            where.append("s.symbol = :symbol")
            params["symbol"] = self.symbol
        if self.strategy:
            where.append("s.strategy_id = :strategy")
            params["strategy"] = self.strategy
        if self.side in ("BUY", "SELL"):
            where.append("s.side = :side")
            params["side"] = self.side
        if self.search:
            where.append("s.symbol ILIKE :search")
            params["search"] = f"%{self.search.strip()}%"
        status_where = ""
        if self.status in STATUSES:
            status_where = "WHERE status = :status"
            params["status"] = self.status
        sql = f"""
            WITH base AS (
                SELECT s.id, s.created_at, s.strategy_id, s.symbol, s.side, s.confidence, s.entry_price,
                       s.take_profit, s.stop_loss, s.decision, s.skip_reason, s.client_order_id,
                       o.position_id AS trade_id, CAST(o.status AS TEXT) AS order_status,
                       {_STATUS_SQL} AS status
                FROM signals s
                LEFT JOIN order_executions o ON o.client_order_id = s.client_order_id
                WHERE {' AND '.join(where)}
            ),
            sig AS (SELECT * FROM base {status_where})
        """
        return sql, params


_COUNTS_SQL = """
    COUNT(*) AS total,
    COUNT(*) FILTER (WHERE side = 'BUY') AS buy,
    COUNT(*) FILTER (WHERE side = 'SELL') AS sell,
    AVG(confidence) AS avg_conf, MIN(confidence) AS min_conf, MAX(confidence) AS max_conf,
    COUNT(*) FILTER (WHERE status = 'executed') AS executed,
    COUNT(*) FILTER (WHERE status = 'skipped') AS skipped,
    COUNT(*) FILTER (WHERE status = 'blocked') AS blocked,
    COUNT(*) FILTER (WHERE status = 'failed') AS failed,
    COUNT(*) FILTER (WHERE status = 'pending') AS pending
"""


def _pct(v) -> Optional[float]:
    return round(float(v) * 100.0, 2) if v is not None else None


def shape_counts(row: Dict) -> Dict:
    total = int(row["total"] or 0)
    executed = int(row["executed"] or 0)
    return {
        "total": total, "buy": int(row["buy"] or 0), "sell": int(row["sell"] or 0),
        "avg_confidence": _pct(row["avg_conf"]), "min_confidence": _pct(row["min_conf"]), "max_confidence": _pct(row["max_conf"]),
        "executed": executed, "skipped": int(row["skipped"] or 0), "blocked": int(row["blocked"] or 0),
        "failed": int(row["failed"] or 0), "pending": int(row["pending"] or 0),
        "conversion_pct": round(executed / total * 100.0, 2) if total else None,
    }


def trend_bucket(since: datetime, until: datetime) -> str:
    return "hour" if (until - since) <= timedelta(days=2) else "day"


async def overview(session, f: SignalFilters) -> Dict:
    cte, params = f.cte()
    kpis = (await session.execute(text(cte + f"SELECT COUNT(DISTINCT symbol) AS coins, {_COUNTS_SQL} FROM sig"), params)).mappings().one()
    coins = (await session.execute(text(cte + f"SELECT symbol, {_COUNTS_SQL} FROM sig GROUP BY symbol"), params)).mappings().fetchall()
    dist_cases = " ".join(f"WHEN confidence < {hi} THEN {i}" for i, (_, hi, _) in enumerate(CONFIDENCE_BUCKETS))
    dist = (await session.execute(text(cte + f"""
        SELECT CASE {dist_cases} ELSE {len(CONFIDENCE_BUCKETS) - 1} END AS b,
               COUNT(*) AS n, COUNT(*) FILTER (WHERE status = 'executed') AS executed
        FROM sig GROUP BY 1
    """), params)).mappings().fetchall()
    by_bucket = {int(r["b"]): r for r in dist}
    # Every coin a bot trades is listed, even with no matching signals, so a
    # quiet coin shows up as 0 instead of silently missing from the table.
    bot_params: Dict = {}
    bot_where = []
    if f.symbol:
        bot_where.append("symbol = :symbol")
        bot_params["symbol"] = f.symbol
    if f.strategy:
        bot_where.append("strategy_id = :strategy")
        bot_params["strategy"] = f.strategy
    if f.search:
        bot_where.append("symbol ILIKE :search")
        bot_params["search"] = f"%{f.search.strip()}%"
    bot_symbols = [r[0] for r in (await session.execute(text(
        "SELECT DISTINCT symbol FROM bots" + (" WHERE " + " AND ".join(bot_where) if bot_where else "")
    ), bot_params)).fetchall()]
    with_signals = {r["symbol"] for r in coins}
    empty = {"total": 0, "buy": 0, "sell": 0, "avg_conf": None, "min_conf": None, "max_conf": None,
             "executed": 0, "skipped": 0, "blocked": 0, "failed": 0, "pending": 0}
    coin_rows = [{"symbol": r["symbol"], **shape_counts(r)} for r in coins] + [
        {"symbol": sym, **shape_counts(empty)} for sym in bot_symbols if sym not in with_signals
    ]
    # Selector options come from the whole time window, ignoring the other
    # filters, so picking a coin doesn't empty the strategy list and vice versa.
    options = (await session.execute(text("""
        SELECT ARRAY(SELECT symbol FROM signals WHERE created_at >= :since AND created_at < :until
                     UNION SELECT symbol FROM bots ORDER BY 1) AS symbols,
               ARRAY(SELECT strategy_id FROM signals WHERE created_at >= :since AND created_at < :until
                     UNION SELECT strategy_id FROM bots ORDER BY 1) AS strategies,
               (SELECT MIN(created_at) FROM signals) AS first_signal_at
    """), {"since": f.since, "until": f.until})).mappings().one()
    return {
        "kpis": {"coins": int(kpis["coins"] or 0), **shape_counts(kpis)},
        "coins": sorted(coin_rows, key=lambda c: (-c["total"], c["symbol"])),
        "distribution": [
            {"label": label, "count": int(by_bucket[i]["n"]) if i in by_bucket else 0,
             "executed": int(by_bucket[i]["executed"]) if i in by_bucket else 0}
            for i, (_, _, label) in enumerate(CONFIDENCE_BUCKETS)
        ],
        "options": {"symbols": list(options["symbols"] or []), "strategies": list(options["strategies"] or [])},
        "first_signal_at": options["first_signal_at"].isoformat() + "Z" if options["first_signal_at"] else None,
    }


async def coin_detail(session, f: SignalFilters, limit: int = 50, offset: int = 0) -> Dict:
    cte, params = f.cte()
    kpis = (await session.execute(text(cte + f"SELECT {_COUNTS_SQL} FROM sig"), params)).mappings().one()
    bucket = trend_bucket(f.since, f.until)
    trend = (await session.execute(text(cte + f"""
        SELECT date_trunc('{bucket}', created_at) AS t, COUNT(*) AS n, AVG(confidence) AS avg_conf,
               COUNT(*) FILTER (WHERE status = 'executed') AS executed
        FROM sig GROUP BY 1 ORDER BY 1
    """), params)).mappings().fetchall()
    history = (await session.execute(text(cte + """
        SELECT * FROM sig ORDER BY created_at DESC, id DESC LIMIT :limit OFFSET :offset
    """), {**params, "limit": limit, "offset": offset})).mappings().fetchall()
    return {
        "symbol": f.symbol,
        "kpis": shape_counts(kpis),
        "bucket": bucket,
        "trend": [{"time": r["t"].isoformat() + "Z", "count": int(r["n"]), "executed": int(r["executed"]),
                   "avg_confidence": _pct(r["avg_conf"])} for r in trend],
        "history": [{
            "id": r["id"], "time": r["created_at"].isoformat() + "Z", "strategy": r["strategy_id"], "side": r["side"],
            "confidence": _pct(r["confidence"]), "entry": r["entry_price"], "take_profit": r["take_profit"],
            "stop_loss": r["stop_loss"], "status": r["status"], "reason": r["skip_reason"],
            "order_status": r["order_status"], "client_order_id": r["client_order_id"], "trade_id": r["trade_id"],
        } for r in history],
        "history_total": shape_counts(kpis)["total"],
    }
