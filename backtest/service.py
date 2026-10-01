"""
Backtest jobs: queued by the API, run one at a time by backtest/worker.py,
results stored in the backtest_* tables (migration c4e7a1d9f2b6).

A run's row holds its whole configuration (enough to rerun it), its
progress while it runs, and its summary metrics and fingerprint after.
Trades, a downsampled equity curve, per-day stats and risk events go in
their own tables. History downloads (data_downloads) run through the same
worker. Nothing here touches live trading state.
"""
import asyncio
import json
import math
import threading
import time
import traceback
from dataclasses import asdict, fields
from datetime import date, datetime, timezone
from typing import Dict, List, Optional

import numpy as np
from sqlalchemy import text

from backtest.data import (
    MINUTE_MS, availability, download_vision, grid_from_cache, import_vision_funding, import_vision_klines,
)
from backtest.report import summarize
from backtest.simulator import DAY_MS, BacktestConfig, BacktestResult, btc_reference, simulate
from backtest.strategies import has_fast_path
from backtest.version import run_fingerprint
from core.logging import setup_logger
from database.connection import AsyncSessionLocal

logger = setup_logger("BacktestService")

CHANNEL = "backtest"
# Candles loaded before the start so indicators are warm (live does the same).
WARMUP_MINUTES = 300
MAX_EQUITY_POINTS = 2000
# A coin needs at least this share of the period's candles to be backtested.
MIN_COVERAGE = 0.5


# --- Config ---------------------------------------------------------------------------

def config_to_dict(config: BacktestConfig) -> Dict:
    return asdict(config)


def config_from_dict(values: Dict) -> BacktestConfig:
    known = {f.name for f in fields(BacktestConfig)}
    unknown = set(values) - known
    if unknown:
        raise ValueError(f"Unknown setting(s): {', '.join(sorted(unknown))}.")
    return BacktestConfig(**values)


def _ms(dt: datetime) -> int:
    return int(dt.replace(tzinfo=timezone.utc).timestamp() * 1000)


def _dt(ms: int) -> datetime:
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).replace(tzinfo=None)


def _utcnow() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _clean(value):
    """JSON-safe: numpy numbers to Python, NaN/inf to None."""
    if isinstance(value, dict):
        return {k: _clean(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_clean(v) for v in value]
    if isinstance(value, (np.floating, float)):
        f = float(value)
        return f if math.isfinite(f) else None
    if isinstance(value, np.integer):
        return int(value)
    return value


def _json(value) -> str:
    return json.dumps(_clean(value))


# --- Queue ----------------------------------------------------------------------------

async def create_run(session, name: str, config: BacktestConfig, symbols: List[str], source: str,
                     start: datetime, end: datetime) -> int:
    run_id = (await session.execute(text("""
        INSERT INTO backtest_runs (name, strategy_id, config, symbols, source, start_at, end_at)
        VALUES (:name, :strategy, CAST(:config AS JSONB), CAST(:symbols AS JSONB), :source, :start, :end)
        RETURNING id
    """), {"name": name, "strategy": config.strategy_id, "config": _json(config_to_dict(config)),
           "symbols": json.dumps(symbols), "source": source, "start": start, "end": end})).scalar()
    await session.execute(text("SELECT pg_notify(:c, :p)"), {"c": CHANNEL, "p": f"run:{run_id}"})
    await session.commit()
    return run_id


async def create_download(session, symbols: List[str], first_month: str, last_month: str) -> int:
    download_id = (await session.execute(text("""
        INSERT INTO data_downloads (symbols, first_month, last_month) VALUES (CAST(:s AS JSONB), :f, :l) RETURNING id
    """), {"s": json.dumps(symbols), "f": first_month, "l": last_month})).scalar()
    await session.execute(text("SELECT pg_notify(:c, :p)"), {"c": CHANNEL, "p": f"download:{download_id}"})
    await session.commit()
    return download_id


async def fail_interrupted() -> int:
    """At worker start: anything still marked running was cut off (one
    worker at a time), so it can't finish -- say so."""
    async with AsyncSessionLocal() as session:
        runs = (await session.execute(text("""
            UPDATE backtest_runs SET status = 'failed', finished_at = :now,
                   error = 'The backtest worker stopped while this was running. Rerun it.'
            WHERE status = 'running' RETURNING id
        """), {"now": _utcnow()})).fetchall()
        await session.execute(text("""
            UPDATE data_downloads SET status = 'failed', finished_at = :now,
                   error = 'The backtest worker stopped during this download. Start it again.'
            WHERE status = 'running'
        """), {"now": _utcnow()})
        await session.commit()
    return len(runs)


async def claim_next_run() -> Optional[Dict]:
    async with AsyncSessionLocal() as session:
        row = (await session.execute(text("""
            UPDATE backtest_runs SET status = 'running', started_at = :now, heartbeat_at = :now, progress = 0,
                   progress_detail = CAST('{"stage": "loading"}' AS JSONB)
            WHERE id = (SELECT id FROM backtest_runs WHERE status = 'queued' ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED)
            RETURNING *
        """), {"now": _utcnow()})).mappings().fetchone()
        await session.commit()
    return dict(row) if row else None


async def claim_next_download() -> Optional[Dict]:
    async with AsyncSessionLocal() as session:
        row = (await session.execute(text("""
            UPDATE data_downloads SET status = 'running', started_at = :now, progress = 0
            WHERE id = (SELECT id FROM data_downloads WHERE status = 'queued' ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED)
            RETURNING *
        """), {"now": _utcnow()})).mappings().fetchone()
        await session.commit()
    return dict(row) if row else None


# --- Results --------------------------------------------------------------------------

def equity_rows(result: BacktestResult, max_points: int = MAX_EQUITY_POINTS) -> List[Dict]:
    """At most max_points points: each bucket's closing equity plus its
    lowest, so a drawdown between two points isn't lost."""
    n = len(result.times)
    if n == 0:
        return []
    step = max(1, math.ceil(n / max_points))
    rows = []
    for i in range(0, n, step):
        j = min(n, i + step)
        rows.append({"t": _dt(int(result.times[j - 1])), "equity": float(result.equity[j - 1]),
                     "equity_min": float(result.equity[i:j].min()), "open_positions": int(result.open_positions[j - 1]),
                     "exposure": float(result.exposure[j - 1])})
    return rows


def daily_rows(result: BacktestResult) -> List[Dict]:
    days: Dict[int, Dict] = {}
    previous = result.initial_equity
    for t, e in zip(result.times, result.equity):
        d = int(t - t % DAY_MS)
        row = days.get(d)
        if row is None:
            row = days[d] = {"day": _dt(d).date(), "start_equity": previous, "min_equity": e, "max_equity": e,
                             "entries": 0, "exits": 0}
        row["end_equity"] = float(e)
        row["min_equity"] = float(min(row["min_equity"], e))
        row["max_equity"] = float(max(row["max_equity"], e))
        previous = float(e)
    for tr in result.trades:
        if tr.seeded:
            continue
        d = tr.entry_time - tr.entry_time % DAY_MS
        if d in days:
            days[d]["entries"] += 1
        if tr.exit_reason != "open" and tr.exit_time is not None:
            d = tr.exit_time - tr.exit_time % DAY_MS
            if d in days:
                days[d]["exits"] += 1
    out = []
    for row in days.values():
        row["pnl"] = row["end_equity"] - row["start_equity"]
        row["start_equity"] = float(row["start_equity"])
        out.append(row)
    return out


def trade_rows(result: BacktestResult) -> List[Dict]:
    rows = []
    for n, t in enumerate((t for t in result.trades if not t.seeded), start=1):
        gross = t.gross(t.exit_price) if t.exit_price is not None and not math.isnan(t.exit_price) else None
        net = t.pnl if gross is not None else None
        rows.append({
            "trade_no": n, "symbol": t.symbol, "side": t.side,
            "entry_time": _dt(t.entry_time), "entry_price": t.entry_price,
            "exit_time": _dt(t.exit_time) if t.exit_time else None,
            "exit_price": t.exit_price if gross is not None else None,
            "qty": t.qty, "leverage": t.leverage, "margin": t.margin,
            "take_profit": t.take_profit, "stop_loss": t.stop_loss, "initial_stop": t.initial_stop,
            "entry_fee": t.entry_fee, "exit_fee": t.exit_fee, "funding": t.funding,
            "gross_pnl": gross, "net_pnl": net,
            "return_pct": net / t.margin * 100.0 if net is not None and t.margin else None,
            "exit_reason": t.exit_reason, "adverse_pct": t.adverse_pct, "confidence": t.confidence,
        })
    return rows


async def save_results(run_id: int, result: BacktestResult, summary: Dict, fingerprint: Dict) -> None:
    async with AsyncSessionLocal() as session:
        for table in ("backtest_trades", "backtest_equity", "backtest_daily", "backtest_events"):
            await session.execute(text(f"DELETE FROM {table} WHERE run_id = :id"), {"id": run_id})
        trades = trade_rows(result)
        if trades:
            await session.execute(text("""
                INSERT INTO backtest_trades (run_id, trade_no, symbol, side, entry_time, entry_price, exit_time, exit_price,
                    qty, leverage, margin, take_profit, stop_loss, initial_stop, entry_fee, exit_fee, funding,
                    gross_pnl, net_pnl, return_pct, exit_reason, adverse_pct, confidence)
                VALUES (:run_id, :trade_no, :symbol, :side, :entry_time, :entry_price, :exit_time, :exit_price,
                    :qty, :leverage, :margin, :take_profit, :stop_loss, :initial_stop, :entry_fee, :exit_fee, :funding,
                    :gross_pnl, :net_pnl, :return_pct, :exit_reason, :adverse_pct, :confidence)
            """), [{**_clean(r), "run_id": run_id, "entry_time": r["entry_time"], "exit_time": r["exit_time"]} for r in trades])
        equity = equity_rows(result)
        if equity:
            await session.execute(text("""
                INSERT INTO backtest_equity (run_id, t, equity, equity_min, open_positions, exposure)
                VALUES (:run_id, :t, :equity, :equity_min, :open_positions, :exposure)
            """), [{**r, "run_id": run_id} for r in equity])
        daily = daily_rows(result)
        if daily:
            await session.execute(text("""
                INSERT INTO backtest_daily (run_id, day, start_equity, end_equity, min_equity, max_equity, pnl, entries, exits)
                VALUES (:run_id, :day, :start_equity, :end_equity, :min_equity, :max_equity, :pnl, :entries, :exits)
            """), [{**r, "run_id": run_id} for r in daily])
        if result.events:
            await session.execute(text("""
                INSERT INTO backtest_events (run_id, time, kind, detail) VALUES (:run_id, :time, :kind, CAST(:detail AS JSONB))
            """), [{"run_id": run_id, "time": _dt(e["time"]), "kind": e["kind"],
                    "detail": _json({k: v for k, v in e.items() if k not in ("time", "kind")})} for e in result.events])
        await session.execute(text("""
            UPDATE backtest_runs SET status = :status, finished_at = :now, progress = 1,
                   metrics = CAST(:metrics AS JSONB), fingerprint = CAST(:fp AS JSONB),
                   progress_detail = CAST(:detail AS JSONB)
            WHERE id = :id
        """), {"status": result.status, "now": _utcnow(), "metrics": _json(summary), "fp": _json(fingerprint),
               "detail": _json({"stage": "done", "trades": len(trades)}), "id": run_id})
        await session.commit()


async def _fail(run_id: int, error: str) -> None:
    async with AsyncSessionLocal() as session:
        await session.execute(text("""
            UPDATE backtest_runs SET status = 'failed', finished_at = :now, error = :error WHERE id = :id
        """), {"now": _utcnow(), "error": error[:4000], "id": run_id})
        await session.commit()


# --- Running a job ----------------------------------------------------------------------

class _Progress:
    """Written by the simulation thread, flushed to the run's row by the
    event loop every second (which also picks up a cancel request)."""
    def __init__(self):
        self.lock = threading.Lock()
        self.fraction = 0.0
        self.detail: Dict = {"stage": "loading"}
        self.cancel = threading.Event()
        self.sim_started: Optional[float] = None

    def set(self, fraction: float, **detail) -> None:
        with self.lock:
            self.fraction = fraction
            self.detail = detail

    def snapshot(self):
        with self.lock:
            return self.fraction, dict(self.detail)


async def _flush_progress(run_id: int, state: _Progress, stop: asyncio.Event) -> None:
    while not stop.is_set():
        fraction, detail = state.snapshot()
        try:
            async with AsyncSessionLocal() as session:
                cancel = (await session.execute(text("""
                    UPDATE backtest_runs SET progress = :p, progress_detail = CAST(:d AS JSONB), heartbeat_at = :now
                    WHERE id = :id RETURNING cancel_requested
                """), {"p": fraction, "d": _json(detail), "now": _utcnow(), "id": run_id})).scalar()
                await session.commit()
            if cancel:
                state.cancel.set()
        except Exception as e:
            logger.warning(f"Couldn't record progress of backtest {run_id}: {e}")
        try:
            await asyncio.wait_for(stop.wait(), timeout=1.0)
        except asyncio.TimeoutError:
            pass


def _run_simulation(run: Dict, config: BacktestConfig, state: _Progress) -> Dict:
    """The CPU-bound part, in a worker thread: load candles, simulate, summarize."""
    symbols, source = list(run["symbols"]), run["source"]
    start_ms, end_ms = _ms(run["start_at"]), _ms(run["end_at"])
    state.set(0.01, stage="loading", coins=len(symbols))
    full = config.use_strategy_code or not has_fast_path(config.strategy_id)
    grid = grid_from_cache(symbols, start_ms, end_ms, source, history_minutes=WARMUP_MINUTES, full=full,
                           **btc_reference(config))
    if not grid.symbols:
        raise ValueError("None of the selected coins has candles for this period. Download the history first.")

    def on_stage(stage, detail):
        if stage == "signals":
            state.set(0.03 + 0.12 * detail["index"] / max(1, detail["count"]), stage="signals",
                      coin=detail["coin"], index=detail["index"] + 1, coins=detail["count"])
        elif stage == "simulating":
            state.sim_started = time.monotonic()
            state.set(0.15, stage="simulating", coins=detail["count"])

    def progress(done, total, trades):
        elapsed = time.monotonic() - (state.sim_started or time.monotonic())
        eta = elapsed / done * (total - done) if done > total * 0.02 else None
        at = start_ms + done * MINUTE_MS
        state.set(0.15 + 0.82 * done / max(1, total), stage="simulating", done=done, total=total, trades=trades,
                  at=_dt(at).isoformat() + "Z", eta_seconds=eta, coins=len(grid.symbols))

    result = simulate(grid, config, start_ms=start_ms, progress=progress, should_cancel=state.cancel.is_set,
                      on_stage=on_stage)
    state.set(0.98, stage="saving", trades=len(result.trades))
    summary = summarize(result)
    summary["coins_run"] = grid.symbols
    summary["coins_without_data"] = sorted(set(symbols) - set(grid.symbols))
    hashed = sorted(set(grid.symbols) | ({grid.reference.symbol} if grid.reference else set()))
    return {"result": result, "summary": summary, "fingerprint": run_fingerprint(config.strategy_id, hashed, source)}


async def process_run(run: Dict) -> str:
    """Runs one claimed backtest to the end; returns its final status."""
    run_id = run["id"]
    state = _Progress()
    stop = asyncio.Event()
    flusher = asyncio.create_task(_flush_progress(run_id, state, stop))
    try:
        config = config_from_dict(run["config"])
        logger.info(f"Backtest {run_id} ({run['name']}): {config.strategy_id}, {len(run['symbols'])} coins, "
                    f"{run['start_at']:%Y-%m-%d} to {run['end_at']:%Y-%m-%d}.")
        out = await asyncio.to_thread(_run_simulation, run, config, state)
        stop.set()
        await flusher
        await save_results(run_id, out["result"], out["summary"], out["fingerprint"])
        logger.info(f"Backtest {run_id} {out['result'].status}: {len(out['result'].trades)} trades.")
        return out["result"].status
    except Exception as e:
        stop.set()
        await flusher
        logger.error(f"Backtest {run_id} failed: {e}\n{traceback.format_exc()}")
        await _fail(run_id, str(e) or type(e).__name__)
        return "failed"


async def process_download(job: Dict) -> str:
    job_id = job["id"]
    symbols = list(job["symbols"])

    async def update(**values):
        sets = ", ".join(f"{k} = :{k}" if k != "detail" else "detail = CAST(:detail AS JSONB)" for k in values)
        async with AsyncSessionLocal() as session:
            await session.execute(text(f"UPDATE data_downloads SET {sets} WHERE id = :id"), {**values, "id": job_id})
            await session.commit()

    try:
        first = datetime.strptime(job["first_month"], "%Y-%m")
        last = datetime.strptime(job["last_month"], "%Y-%m")
        months = []
        while first <= last:
            months.append(first.strftime("%Y-%m"))
            first = first.replace(year=first.year + (first.month == 12), month=first.month % 12 + 1)
        await update(progress=0.02, detail=json.dumps({"stage": "downloading", "files": len(symbols) * len(months) * 2}))
        saved = await download_vision(symbols, months)
        for i, symbol in enumerate(symbols):
            await asyncio.to_thread(import_vision_klines, symbol)
            await asyncio.to_thread(import_vision_funding, symbol)
            await update(progress=0.5 + 0.5 * (i + 1) / len(symbols),
                         detail=json.dumps({"stage": "importing", "coin": symbol, "index": i + 1, "coins": len(symbols), **saved}))
        await update(status="completed", progress=1.0, finished_at=_utcnow())
        return "completed"
    except Exception as e:
        logger.error(f"Download {job_id} failed: {e}")
        await update(status="failed", error=str(e)[:4000], finished_at=_utcnow())
        return "failed"


# --- Checks the API runs before queuing -------------------------------------------------

def check_data(symbols: List[str], start: datetime, end: datetime, source: str) -> Dict:
    """Which of the coins have enough cached candles for the period, and
    what's missing (months to download, estimated size)."""
    rows = availability(symbols, _ms(start), _ms(end), source)
    ready = [r["symbol"] for r in rows if r["coverage"] >= MIN_COVERAGE]
    missing_months = sorted({m for r in rows for m in r["missing_months"]})
    files = sum(len(r["missing_months"]) for r in rows)
    return {
        "coins": rows, "ready": ready, "not_ready": [r["symbol"] for r in rows if r["coverage"] < MIN_COVERAGE],
        "missing_months": missing_months,
        # About 1.6 MB per coin-month of 1m candles on data.binance.vision.
        "download_mb": round(files * 1.6, 1),
    }


_candle_cost: Dict[str, float] = {}


def seconds_per_candle(strategy_id: str) -> float:
    """What one candle costs through the strategy's own code, timed once on
    400 synthetic candles (strategies range from ~0.1 to ~5 ms)."""
    if strategy_id not in _candle_cost:
        from backtest.strategies import StrategyCodeSource, _run_sync
        from core.models.events import CandleEvent
        params = {"grid_lower": 1.0, "grid_upper": 1e9} if strategy_id == "GRID_V1" else {}
        source = StrategyCodeSource(strategy_id, params, 20.0, ["BENCHUSDT"],
                                    {"stop_loss_enabled": True, "stop_loss_pct": 1.0, "take_profit_pct": 1.0,
                                     "investment_amount": 10_000.0})
        strategy = source.instances[0]
        rng = np.random.default_rng(0)
        closes = 100 * np.exp(np.cumsum(rng.normal(0, 0.001, 400)))
        started = None
        for i, c in enumerate(closes):
            if i == 100:
                started = time.perf_counter()
            candle = CandleEvent(symbol="BENCHUSDT", interval="1m", open=c, high=c * 1.001, low=c * 0.999, close=c,
                                 volume=1.0, is_closed=True, timestamp=_dt(1_790_000_000_000 + i * MINUTE_MS))
            _run_sync(strategy.process_candle(candle))
        _candle_cost[strategy_id] = (time.perf_counter() - started) / 300
    return _candle_cost[strategy_id]


def estimate_seconds(config: BacktestConfig, coins: int, start: datetime, end: datetime) -> float:
    """Rough run time, from measurements on this machine: a year of 100
    coins through Goal Hunter's fast path took 113 s -- loading ~0.22 us,
    signals ~0.76 us and the portfolio loop ~1.17 us per coin-minute. A
    strategy's own code adds its per-candle cost at its timeframe."""
    from backtest.data import TIMEFRAMES
    coin_minutes = max(0, (_ms(end) - _ms(start)) // MINUTE_MS) * coins
    if has_fast_path(config.strategy_id) and not config.use_strategy_code:
        seconds = coin_minutes * 2.2e-6
    else:
        candles = coin_minutes / TIMEFRAMES[config.timeframe]
        seconds = coin_minutes * 1.5e-6 + candles * seconds_per_candle(config.strategy_id)
    # The worker runs at below-normal priority beside the live processes:
    # that same year took 370 s there, ~3.2x the foreground timing.
    return 5 + seconds * WORKER_SLOWDOWN


WORKER_SLOWDOWN = 3.2
