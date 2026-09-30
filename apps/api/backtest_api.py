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

@router.get("/runs/{run_id}/trades")
async def get_trades(
    run_id: int,
    session: AsyncSession = Depends(get_db_session),
    offset: int = Query(0, ge=0),
    limit: int = Query(50, ge=1, le=10_000),
    sort: str = "trade_no",
    direction: str = Query("asc", pattern="^(asc|desc)$"),
    search: str = "",
    reason: str = "",
    outcome: str = Query("", pattern="^(|win|loss)$"),
):
    await _get_run(session, run_id)
    if sort not in _TRADE_SORTS:
        raise HTTPException(status_code=422, detail=f"Can't sort by {sort!r}.")
    where = ["run_id = :id"]
    params = {"id": run_id, "offset": offset, "limit": limit}
    if search:
        where.append("symbol ILIKE :search")
        params["search"] = f"%{search.strip()}%"
    if reason:
        where.append("exit_reason = :reason")
        params["reason"] = reason
    if outcome:
        where.append("net_pnl > 0" if outcome == "win" else "net_pnl <= 0")
    clause = " AND ".join(where)
    total = (await session.execute(text(f"SELECT COUNT(*) FROM backtest_trades WHERE {clause}"), params)).scalar()
    rows = (await session.execute(text(f"""
        SELECT * FROM backtest_trades WHERE {clause}
        ORDER BY {sort} {direction} NULLS LAST, trade_no OFFSET :offset LIMIT :limit
    """), params)).mappings().fetchall()
    return {"total": total, "rows": [{k: (_iso(v) if isinstance(v, datetime) else v) for k, v in r.items()
                                       if k not in ("id", "run_id")} for r in rows]}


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
