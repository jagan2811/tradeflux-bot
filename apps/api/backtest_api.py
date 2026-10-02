"""
Backtesting endpoints for the dashboard's Backtesting screen.

The API only queues work and reads results: backtests and history
downloads run in backtest/worker.py (a separate, supervised process), so a
year-long run never blocks the API or the trading engine. Mutating calls
need the dashboard's API key, like every other control endpoint.
"""
import json
import math
from datetime import date, datetime, timezone
from typing import Dict, List, Optional

import numpy as np
from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel, Field
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from apps.api.dependencies import get_db_session, verify_api_key, verify_local_access
from backtest import service
from backtest.data import DATA_DIR, MINUTE_MS, TIMEFRAMES, index_entry, load_cached_klines
from backtest.strategies import catalog, strategy_class

router = APIRouter(prefix="/api/backtest", tags=["backtest"])
_WRITE = [Depends(verify_local_access), Depends(verify_api_key)]
_SOURCES = ("mainnet", "demo")
_TRADE_SORTS = {
    "trade_no", "symbol", "side", "entry_time", "exit_time", "entry_price", "exit_price", "qty", "margin",
    "gross_pnl", "net_pnl", "return_pct", "exit_reason", "adverse_pct", "funding", "entry_fee",
}


def _utc(value: str) -> datetime:
    """An ISO date or datetime, read as UTC."""
    try:
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        raise HTTPException(status_code=422, detail=f"{value!r} isn't a date (use YYYY-MM-DD).")
    return dt.astimezone(timezone.utc).replace(tzinfo=None) if dt.tzinfo else dt


def _iso(dt) -> Optional[str]:
    return dt.isoformat() + "Z" if isinstance(dt, datetime) else (dt.isoformat() if isinstance(dt, date) else None)


class PeriodPayload(BaseModel):
    symbols: List[str] = Field(min_length=1, max_length=300)
    start: str
    end: str
    source: str = "mainnet"


class RunPayload(PeriodPayload):
    name: Optional[str] = Field(default=None, max_length=120)
    config: Dict = Field(default_factory=dict)
    # Run the coins that have data and leave out the rest, instead of refusing.
    skip_missing: bool = False


class RenamePayload(BaseModel):
    name: str = Field(min_length=1, max_length=120)


class DownloadPayload(BaseModel):
    symbols: List[str] = Field(min_length=1, max_length=300)
    first_month: str = Field(pattern=r"^\d{4}-\d{2}$")
    last_month: str = Field(pattern=r"^\d{4}-\d{2}$")


def _period(payload: PeriodPayload):
    if payload.source not in _SOURCES:
        raise HTTPException(status_code=422, detail="Source must be 'mainnet' or 'demo'.")
    start, end = _utc(payload.start), _utc(payload.end)
    if end <= start:
        raise HTTPException(status_code=422, detail="The end date must be after the start date.")
    if (end - start).total_seconds() < 3600:
        raise HTTPException(status_code=422, detail="The period must be at least an hour.")
    symbols = sorted({s.strip().upper() for s in payload.symbols if s.strip()})
    return symbols, start, end


def _config(values: Dict):
    try:
        config = service.config_from_dict(values)
        strategy_class(config.strategy_id)
    except (ValueError, TypeError) as e:
        raise HTTPException(status_code=422, detail=str(e))
    problems = config.validate()
    if problems:
        raise HTTPException(status_code=422, detail=" ".join(problems))
    return config


# --- Setup ------------------------------------------------------------------------------

@router.get("/strategies")
async def list_strategies():
    """Every strategy the backtester can run, with its parameters."""
    return catalog()


@router.get("/defaults")
async def get_defaults():
    """The default configuration: the live settings."""
    return {**service.config_to_dict(service.BacktestConfig()), "timeframes": list(TIMEFRAMES)}


@router.get("/coins")
async def list_coins(session: AsyncSession = Depends(get_db_session)):
    """The bots' coins and every coin with downloaded history per source,
    with its first and last candle (ms)."""
    bots = [r[0] for r in (await session.execute(text("SELECT symbol FROM bots ORDER BY symbol"))).fetchall()]
    cached = {}
    for source in _SOURCES:
        folder = DATA_DIR / "klines" / source
        names = sorted(p.stem for p in folder.glob("*.npz")) if folder.exists() else []
        rows = []
        for name in names:
            entry = index_entry(source, name) or {}
            rows.append({"symbol": name, "first": entry.get("first"), "last": entry.get("last")})
        cached[source] = rows
    return {"bot_coins": bots, "cached": cached}


@router.post("/availability")
async def check_availability(payload: PeriodPayload):
    """How much of the period each coin's downloaded history covers, and
    what a download of the missing months would take."""
    symbols, start, end = _period(payload)
    return service.check_data(symbols, start, end, payload.source)


@router.post("/estimate")
async def estimate(payload: RunPayload):
    symbols, start, end = _period(payload)
    config = _config(payload.config)
    seconds = service.estimate_seconds(config, len(symbols), start, end)
    return {"seconds": seconds, "fast_path": _path(config) == "fast"}


def _path(config) -> str:
    from backtest.strategies import has_fast_path
    return "fast" if has_fast_path(config.strategy_id) and not config.use_strategy_code else "strategy code"


# --- Runs ---------------------------------------------------------------------------------

@router.post("/runs", dependencies=_WRITE)
async def create_run(payload: RunPayload, session: AsyncSession = Depends(get_db_session)):
    symbols, start, end = _period(payload)
    config = _config(payload.config)
    data = service.check_data(symbols, start, end, payload.source)
    if data["not_ready"]:
        if not payload.skip_missing or not data["ready"]:
            raise HTTPException(status_code=409, detail={
                "message": f"{len(data['not_ready'])} of {len(symbols)} coins don't have enough history for this period.",
                **data,
            })
        symbols = data["ready"]
    strategy = next(e["name"] for e in catalog() if e["id"] == config.strategy_id)
    name = payload.name or f"{strategy} · {len(symbols)} coins · {start:%d %b %Y} – {end:%d %b %Y}"
    run_id = await service.create_run(session, name, config, symbols, payload.source, start, end)
    return {"id": run_id, "name": name, "symbols": symbols, "estimate_seconds": service.estimate_seconds(config, len(symbols), start, end)}


def _run_row(r) -> Dict:
    m = r["metrics"] or {}
    return {
        "id": r["id"], "name": r["name"], "status": r["status"], "strategy_id": r["strategy_id"],
        "coins": len(r["symbols"]), "source": r["source"],
        "start": _iso(r["start_at"]), "end": _iso(r["end_at"]),
        "created_at": _iso(r["created_at"]), "started_at": _iso(r["started_at"]), "finished_at": _iso(r["finished_at"]),
        "progress": r["progress"], "progress_detail": r["progress_detail"], "error": r["error"],
        "initial_equity": (r["config"] or {}).get("initial_equity"),
        "final_equity": m.get("final_equity"), "return_pct": m.get("return_pct"),
        "max_drawdown_pct": (m.get("max_drawdown") or {}).get("pct"), "trades": m.get("trades"),
        "timeframe": (r["config"] or {}).get("timeframe"),
    }


@router.get("/runs")
async def list_runs(session: AsyncSession = Depends(get_db_session)):
    rows = (await session.execute(text("SELECT * FROM backtest_runs ORDER BY id DESC LIMIT 500"))).mappings().fetchall()
    return [_run_row(r) for r in rows]


async def _get_run(session, run_id: int):
    row = (await session.execute(text("SELECT * FROM backtest_runs WHERE id = :id"), {"id": run_id})).mappings().fetchone()
    if row is None:
        raise HTTPException(status_code=404, detail="No such backtest.")
    return row


@router.get("/runs/{run_id}")
async def get_run(run_id: int, session: AsyncSession = Depends(get_db_session)):
    row = await _get_run(session, run_id)
    return {**_run_row(row), "config": row["config"], "symbols": row["symbols"], "metrics": row["metrics"],
            "fingerprint": row["fingerprint"]}


@router.patch("/runs/{run_id}", dependencies=_WRITE)
async def rename_run(run_id: int, payload: RenamePayload, session: AsyncSession = Depends(get_db_session)):
    await _get_run(session, run_id)
    await session.execute(text("UPDATE backtest_runs SET name = :n WHERE id = :id"), {"n": payload.name.strip(), "id": run_id})
    await session.commit()
    return {"id": run_id, "name": payload.name.strip()}


@router.post("/runs/{run_id}/cancel", dependencies=_WRITE)
async def cancel_run(run_id: int, session: AsyncSession = Depends(get_db_session)):
    row = await _get_run(session, run_id)
    if row["status"] == "queued":
        await session.execute(text("""
            UPDATE backtest_runs SET status = 'cancelled', finished_at = (NOW() AT TIME ZONE 'UTC') WHERE id = :id AND status = 'queued'
        """), {"id": run_id})
    elif row["status"] == "running":
        await session.execute(text("UPDATE backtest_runs SET cancel_requested = TRUE WHERE id = :id"), {"id": run_id})
    else:
        raise HTTPException(status_code=409, detail=f"This backtest is already {row['status']}.")
    await session.commit()
    return {"id": run_id, "status": "cancelled" if row["status"] == "queued" else "cancelling"}


@router.post("/runs/{run_id}/rerun", dependencies=_WRITE)
async def rerun(run_id: int, session: AsyncSession = Depends(get_db_session)):
    row = await _get_run(session, run_id)
    config = _config(row["config"])
    name = f"{row['name']} (rerun)"[:120]
    new_id = await service.create_run(session, name, config, list(row["symbols"]), row["source"], row["start_at"], row["end_at"])
    return {"id": new_id, "name": name}


@router.delete("/runs/{run_id}", dependencies=_WRITE)
async def delete_run(run_id: int, session: AsyncSession = Depends(get_db_session)):
    row = await _get_run(session, run_id)
    if row["status"] == "running":
        raise HTTPException(status_code=409, detail="Cancel the backtest before deleting it.")
    await session.execute(text("DELETE FROM backtest_runs WHERE id = :id"), {"id": run_id})
    await session.commit()
    return {"deleted": run_id}


# --- Results ------------------------------------------------------------------------------

def _trade_filter(run_id: int, search: str = "", reason: str = "", outcome: str = "", side: str = "",
                  start: str = "", end: str = ""):
    """WHERE clause and parameters for a run's trades, shared by the list and
    its CSV. start/end bound the entry time (end excluded)."""
    where = ["run_id = :id"]
    params = {"id": run_id}
    if search:
        where.append("symbol ILIKE :search")
        params["search"] = f"%{search.strip()}%"
    if reason:
        where.append("exit_reason = :reason")
        params["reason"] = reason
    if outcome:
        where.append("net_pnl > 0" if outcome == "win" else "net_pnl <= 0")
    if side:
        where.append("side > 0" if side == "long" else "side < 0")
    if start:
        where.append("entry_time >= :start")
        params["start"] = _utc(start)
    if end:
        where.append("entry_time < :end")
        params["end"] = _utc(end)
    return " AND ".join(where), params


_TRADE_FILTERS = dict(
    search=Query(""), reason=Query(""), outcome=Query("", pattern="^(|win|loss)$"),
    side=Query("", pattern="^(|long|short)$"), start=Query(""), end=Query(""),
)


@router.get("/runs/{run_id}/trades")
async def get_trades(
    run_id: int,
    session: AsyncSession = Depends(get_db_session),
    offset: int = Query(0, ge=0),
    limit: int = Query(50, ge=1, le=10_000),
    sort: str = "trade_no",
    direction: str = Query("asc", pattern="^(asc|desc)$"),
    search: str = _TRADE_FILTERS["search"],
    reason: str = _TRADE_FILTERS["reason"],
    outcome: str = _TRADE_FILTERS["outcome"],
    side: str = _TRADE_FILTERS["side"],
    start: str = _TRADE_FILTERS["start"],
    end: str = _TRADE_FILTERS["end"],
):
    """A page of a run's trades, plus totals for every trade the filters match."""
    await _get_run(session, run_id)
    if sort not in _TRADE_SORTS:
        raise HTTPException(status_code=422, detail=f"Can't sort by {sort!r}.")
    clause, params = _trade_filter(run_id, search, reason, outcome, side, start, end)
    summary = (await session.execute(text(f"""
        SELECT COUNT(*) AS trades, COALESCE(SUM(net_pnl), 0) AS net,
               AVG(CASE WHEN net_pnl > 0 THEN 100.0 ELSE 0.0 END) AS win_rate,
               AVG(EXTRACT(EPOCH FROM (exit_time - entry_time)) / 60.0) AS avg_hold_minutes
        FROM backtest_trades WHERE {clause}
    """), params)).mappings().one()
    rows = (await session.execute(text(f"""
        SELECT * FROM backtest_trades WHERE {clause}
        ORDER BY {sort} {direction} NULLS LAST, trade_no OFFSET :offset LIMIT :limit
    """), {**params, "offset": offset, "limit": limit})).mappings().fetchall()
    return {
        "total": summary["trades"],
        "summary": {k: (float(v) if v is not None and k != "trades" else v) for k, v in summary.items()},
        "rows": [{k: (_iso(v) if isinstance(v, datetime) else v) for k, v in r.items() if k not in ("id", "run_id")} for r in rows],
    }


@router.get("/runs/{run_id}/equity")
async def get_equity(run_id: int, session: AsyncSession = Depends(get_db_session)):
    await _get_run(session, run_id)
    rows = (await session.execute(text(
        "SELECT t, equity, equity_min, open_positions, exposure FROM backtest_equity WHERE run_id = :id ORDER BY t"
    ), {"id": run_id})).mappings().fetchall()
    return [{**r, "t": _iso(r["t"])} for r in rows]


@router.get("/runs/{run_id}/daily")
async def get_daily(run_id: int, session: AsyncSession = Depends(get_db_session)):
    await _get_run(session, run_id)
    rows = (await session.execute(text(
        "SELECT * FROM backtest_daily WHERE run_id = :id ORDER BY day"
    ), {"id": run_id})).mappings().fetchall()
    return [{**{k: v for k, v in r.items() if k != "run_id"}, "day": _iso(r["day"])} for r in rows]


@router.get("/runs/{run_id}/events")
async def get_events(run_id: int, session: AsyncSession = Depends(get_db_session)):
    await _get_run(session, run_id)
    rows = (await session.execute(text(
        "SELECT time, kind, detail FROM backtest_events WHERE run_id = :id ORDER BY time, id"
    ), {"id": run_id})).mappings().fetchall()
    return [{**r, "time": _iso(r["time"])} for r in rows]


@router.get("/runs/{run_id}/candles")
async def get_candles(run_id: int, symbol: str, start: str, end: str, session: AsyncSession = Depends(get_db_session),
                      points: int = Query(600, ge=50, le=3000)):
    """The coin's candles around a trade, for its price chart, at the
    coarsest of 1m-1d that keeps them within `points`."""
    row = await _get_run(session, run_id)
    if symbol not in row["symbols"]:
        raise HTTPException(status_code=404, detail=f"{symbol} isn't in this backtest.")
    k = load_cached_klines(row["source"], symbol)
    if k is None:
        return {"interval": None, "candles": []}
    a = int(_utc(start).replace(tzinfo=timezone.utc).timestamp() * 1000)
    b = int(_utc(end).replace(tzinfo=timezone.utc).timestamp() * 1000)
    minutes = max(1, (b - a) // MINUTE_MS)
    interval = next((name for name, m in TIMEFRAMES.items() if minutes / m <= points), "1d")
    step = TIMEFRAMES[interval] * MINUTE_MS
    inside = (k["open_time"] >= a - a % step) & (k["open_time"] < b)
    t = k["open_time"][inside]
    if not len(t):
        return {"interval": interval, "candles": []}
    buckets = t - t % step
    edges = np.nonzero(np.r_[True, buckets[1:] != buckets[:-1]])[0]
    ends = np.r_[edges[1:], len(t)]
    o, h, lo, c = (k[f][inside] for f in ("open", "high", "low", "close"))
    candles = [{"t": int(buckets[s]), "o": float(o[s]), "h": float(h[s:e].max()), "l": float(lo[s:e].min()), "c": float(c[e - 1])}
               for s, e in zip(edges, ends)]
    return {"interval": interval, "candles": candles}


# --- Analytics, comparison and exports (BT4) ----------------------------------------------

# Return on margin, % -- a trade can lose several times its margin on cross margin.
_RETURN_BUCKETS = [(None, -100), (-100, -50), (-50, -20), (-20, -5), (-5, 0), (0, 5), (5, 10), (10, 20), (20, 50), (50, None)]
# Trading sessions by UTC entry hour.
_SESSIONS = [("Asia", 0, 8), ("Europe", 8, 16), ("US", 16, 24)]


def _bucket_label(lo, hi) -> str:
    if lo is None:
        return f"< {hi}%"
    if hi is None:
        return f"{lo}%+"
    return f"{lo} to {hi}%"


def _monthly(daily_rows) -> List[Dict]:
    months: Dict[str, Dict] = {}
    for d in daily_rows:
        key = d["day"].strftime("%Y-%m")
        m = months.setdefault(key, {"month": key, "start_equity": d["start_equity"], "trades": 0})
        m["end_equity"] = d["end_equity"]
        m["trades"] += d["entries"]
    for m in months.values():
        m["net"] = m["end_equity"] - m["start_equity"]
        m["return_pct"] = m["net"] / m["start_equity"] * 100.0 if m["start_equity"] else 0.0
    return list(months.values())


async def _costs(session, run_id: int, config: Dict) -> Dict:
    """Where a run's costs went. Fees and funding are stored per trade;
    slippage isn't, so it's estimated from the run's configured slippage on
    its market fills (limit fills have none; positions still open haven't
    paid an exit yet)."""
    entry_slip = 0.0 if config.get("entry_order") == "limit" else (config.get("entry_slippage_pct") or 0.0) / 100.0
    exit_slip = (config.get("exit_slippage_pct") or 0.0) / 100.0
    tp_slip = 0.0 if config.get("take_profit_order") == "limit" else exit_slip
    close_all_slip = (config.get("close_all_slippage_pct") or 0.0) / 100.0
    r = (await session.execute(text("""
        SELECT COALESCE(SUM(entry_fee), 0) AS entry_fees, COALESCE(SUM(exit_fee), 0) AS exit_fees,
               COALESCE(SUM(funding), 0) AS funding,
               COALESCE(SUM(qty * entry_price), 0) AS entry_value,
               COALESCE(SUM(CASE WHEN exit_reason <> 'open' THEN qty * exit_price ELSE 0 END), 0) AS exit_value,
               COALESCE(SUM(CASE WHEN gross_pnl > 0 THEN gross_pnl ELSE 0 END), 0) AS gross_profit,
               COALESCE(SUM(CASE WHEN exit_reason = 'take_profit' THEN qty * exit_price ELSE 0 END), 0) AS tp_value,
               COALESCE(SUM(CASE WHEN exit_reason IN ('stop_loss', 'trailing_stop', 'max_hold') THEN qty * exit_price ELSE 0 END), 0) AS market_exit_value,
               COALESCE(SUM(CASE WHEN exit_reason IN ('drawdown', 'liquidation') THEN qty * exit_price ELSE 0 END), 0) AS close_all_value
        FROM backtest_trades WHERE run_id = :id
    """), {"id": run_id})).mappings().one()
    r = {k: float(v) for k, v in r.items()}
    slippage = (r["entry_value"] * entry_slip + r["tp_value"] * tp_slip
                + r["market_exit_value"] * exit_slip + r["close_all_value"] * close_all_slip)
    return {
        "entry_fees": r["entry_fees"], "exit_fees": r["exit_fees"], "funding": r["funding"],
        "slippage_estimate": slippage,
        "traded_value": r["entry_value"] + r["exit_value"], "gross_profit": r["gross_profit"],
    }


@router.get("/runs/{run_id}/analytics")
async def get_analytics(run_id: int, session: AsyncSession = Depends(get_db_session)):
    """Everything the Analytics view charts, computed from the stored run."""
    row = await _get_run(session, run_id)
    m = row["metrics"] or {}
    params = {"id": run_id}

    exits = (await session.execute(text("""
        SELECT exit_reason, COUNT(*) AS trades, COALESCE(SUM(net_pnl), 0) AS net
        FROM backtest_trades WHERE run_id = :id GROUP BY exit_reason ORDER BY COUNT(*) DESC
    """), params)).mappings().fetchall()
    sides = (await session.execute(text("""
        SELECT side, COUNT(*) AS trades, AVG(CASE WHEN net_pnl > 0 THEN 1.0 ELSE 0.0 END) * 100 AS win_rate,
               COALESCE(SUM(net_pnl), 0) AS net
        FROM backtest_trades WHERE run_id = :id GROUP BY side
    """), params)).mappings().fetchall()
    coins = (await session.execute(text("""
        SELECT symbol, COUNT(*) AS trades, AVG(CASE WHEN net_pnl > 0 THEN 1.0 ELSE 0.0 END) * 100 AS win_rate,
               COALESCE(SUM(net_pnl), 0) AS net, AVG(return_pct) AS avg_return
        FROM backtest_trades WHERE run_id = :id GROUP BY symbol ORDER BY SUM(net_pnl) DESC NULLS LAST
    """), params)).mappings().fetchall()
    hours = (await session.execute(text("""
        SELECT EXTRACT(HOUR FROM entry_time)::int AS hour, COUNT(*) AS trades,
               SUM(CASE WHEN net_pnl > 0 THEN 1 ELSE 0 END) AS wins, COALESCE(SUM(net_pnl), 0) AS net
        FROM backtest_trades WHERE run_id = :id GROUP BY 1
    """), params)).mappings().fetchall()
    returns = [r[0] for r in (await session.execute(text(
        "SELECT return_pct FROM backtest_trades WHERE run_id = :id AND return_pct IS NOT NULL"
    ), params)).fetchall()]
    daily = (await session.execute(text(
        "SELECT day, start_equity, end_equity, entries FROM backtest_daily WHERE run_id = :id ORDER BY day"
    ), params)).mappings().fetchall()

    sessions = []
    for name, a, b in _SESSIONS:
        in_session = [h for h in hours if a <= h["hour"] < b]
        trades = sum(h["trades"] for h in in_session)
        sessions.append({"session": f"{name} {a:02d}–{b:02d}", "trades": trades,
                         "win_rate": sum(h["wins"] for h in in_session) / trades * 100.0 if trades else None,
                         "net": float(sum(h["net"] for h in in_session))})
    distribution = []
    for lo, hi in _RETURN_BUCKETS:
        count = sum(1 for r in returns if (lo is None or r >= lo) and (hi is None or r < hi))
        distribution.append({"label": _bucket_label(lo, hi), "count": count, "positive": lo is not None and lo >= 0})

    costs = await _costs(session, run_id, row["config"] or {})

    avg_win, avg_loss = m.get("avg_win"), m.get("avg_loss")
    payoff = avg_win / abs(avg_loss) if avg_win and avg_loss else None
    return {
        "monthly": _monthly(daily),
        "risk_reward": {
            "avg_win": avg_win, "avg_loss": avg_loss, "payoff_ratio": payoff,
            # With payoff b, breaking even needs a win rate of 1 / (1 + b).
            "breakeven_win_rate": 100.0 / (1 + payoff) if payoff else None,
            "win_rate": m.get("closed_win_rate"),
            "wins_per_loss": abs(avg_loss) / avg_win if avg_win and avg_loss else None,
        },
        "exits": [{"reason": e["exit_reason"], "trades": e["trades"], "net": float(e["net"])} for e in exits],
        "sides": [{"side": "long" if s["side"] > 0 else "short", "trades": s["trades"], "win_rate": float(s["win_rate"]), "net": float(s["net"])} for s in sides],
        "coins": [{**dict(c), "win_rate": float(c["win_rate"]), "net": float(c["net"]),
                   "avg_return": float(c["avg_return"]) if c["avg_return"] is not None else None} for c in coins],
        "sessions": sessions,
        "hours": sorted(({"hour": h["hour"], "trades": h["trades"], "net": float(h["net"])} for h in hours), key=lambda h: h["hour"]),
        "distribution": distribution,
        "streaks": m.get("streaks"),
        "costs": costs,
    }


def _downsample(rows: List[Dict], points: int) -> List[Dict]:
    if len(rows) <= points:
        return rows
    step = math.ceil(len(rows) / points)
    return rows[::step] + ([rows[-1]] if (len(rows) - 1) % step else [])


@router.get("/compare")
async def compare_runs(ids: str, session: AsyncSession = Depends(get_db_session)):
    """Up to four runs side by side: summary, configuration, monthly returns
    and each equity curve as % return from its own start."""
    try:
        run_ids = [int(x) for x in ids.split(",") if x.strip()][:4]
    except ValueError:
        raise HTTPException(status_code=422, detail="ids must be run numbers separated by commas.")
    if not run_ids:
        raise HTTPException(status_code=422, detail="Pick at least one run to compare.")
    out = []
    for run_id in run_ids:
        row = await _get_run(session, run_id)
        initial = (row["config"] or {}).get("initial_equity") or 1.0
        equity = (await session.execute(text(
            "SELECT t, equity FROM backtest_equity WHERE run_id = :id ORDER BY t"
        ), {"id": run_id})).mappings().fetchall()
        curve = [{"t": _iso(e["t"]), "return_pct": (e["equity"] / initial - 1) * 100.0} for e in equity]
        daily = (await session.execute(text(
            "SELECT day, start_equity, end_equity, entries FROM backtest_daily WHERE run_id = :id ORDER BY day"
        ), {"id": run_id})).mappings().fetchall()
        out.append({**_run_row(row), "config": row["config"], "metrics": row["metrics"],
                    "monthly": _monthly(daily), "equity": _downsample(curve, 600)})
    return out


def _csv_response(rows, columns: List[str], filename: str):
    import csv
    import io
    from fastapi.responses import StreamingResponse

    def generate():
        buffer = io.StringIO()
        writer = csv.writer(buffer)
        writer.writerow(columns)
        yield buffer.getvalue()
        for r in rows:
            buffer.seek(0)
            buffer.truncate()
            writer.writerow([_iso(r[c]) if isinstance(r[c], (datetime, date)) else r[c] for c in columns])
            yield buffer.getvalue()

    return StreamingResponse(generate(), media_type="text/csv",
                             headers={"Content-Disposition": f'attachment; filename="{filename}"'})


@router.get("/runs/{run_id}/trades.csv")
async def export_trades(
    run_id: int,
    session: AsyncSession = Depends(get_db_session),
    search: str = _TRADE_FILTERS["search"],
    reason: str = _TRADE_FILTERS["reason"],
    outcome: str = _TRADE_FILTERS["outcome"],
    side: str = _TRADE_FILTERS["side"],
    start: str = _TRADE_FILTERS["start"],
    end: str = _TRADE_FILTERS["end"],
):
    """The trades as CSV -- the same filters as the list, all trades by default."""
    await _get_run(session, run_id)
    clause, params = _trade_filter(run_id, search, reason, outcome, side, start, end)
    columns = ["trade_no", "symbol", "side", "entry_time", "entry_price", "exit_time", "exit_price", "qty", "leverage",
               "margin", "take_profit", "stop_loss", "initial_stop", "gross_pnl", "entry_fee", "exit_fee", "funding",
               "net_pnl", "return_pct", "adverse_pct", "exit_reason", "confidence"]
    rows = (await session.execute(text(
        f"SELECT {', '.join(columns)} FROM backtest_trades WHERE {clause} ORDER BY trade_no"
    ), params)).mappings().fetchall()
    return _csv_response(rows, columns, f"backtest-{run_id}-trades.csv")


@router.get("/runs/{run_id}/equity.csv")
async def export_equity(run_id: int, session: AsyncSession = Depends(get_db_session)):
    await _get_run(session, run_id)
    columns = ["t", "equity", "equity_min", "open_positions", "exposure"]
    rows = (await session.execute(text(
        f"SELECT {', '.join(columns)} FROM backtest_equity WHERE run_id = :id ORDER BY t"
    ), {"id": run_id})).mappings().fetchall()
    return _csv_response(rows, columns, f"backtest-{run_id}-equity.csv")

# --- Downloads and the worker ------------------------------------------------------------

@router.post("/downloads", dependencies=_WRITE)
async def start_download(payload: DownloadPayload, session: AsyncSession = Depends(get_db_session)):
    if payload.last_month < payload.first_month:
        raise HTTPException(status_code=422, detail="The last month must not be before the first.")
    today = datetime.now(timezone.utc).strftime("%Y-%m")
    if payload.last_month >= today:
        raise HTTPException(status_code=422, detail="Binance publishes a month's archive after it ends; pick an earlier last month.")
    symbols = sorted({s.strip().upper() for s in payload.symbols})
    download_id = await service.create_download(session, symbols, payload.first_month, payload.last_month)
    return {"id": download_id}


@router.get("/downloads/{download_id}")
async def get_download(download_id: int, session: AsyncSession = Depends(get_db_session)):
    row = (await session.execute(text("SELECT * FROM data_downloads WHERE id = :id"), {"id": download_id})).mappings().fetchone()
    if row is None:
        raise HTTPException(status_code=404, detail="No such download.")
    return {**{k: (_iso(v) if isinstance(v, datetime) else v) for k, v in row.items()}}


@router.get("/worker")
async def worker_status(session: AsyncSession = Depends(get_db_session)):
    age = (await session.execute(text(
        "SELECT EXTRACT(EPOCH FROM (NOW() - updated_at)) FROM process_heartbeats WHERE process_name = 'backtest_worker'"
    ))).scalar()
    queued = (await session.execute(text("SELECT COUNT(*) FROM backtest_runs WHERE status = 'queued'"))).scalar()
    return {"running": age is not None and float(age) < 60, "heartbeat_age": float(age) if age is not None else None,
            "queued": queued}
