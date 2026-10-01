"""
Command line for the backtester.

    python -m backtest.run fetch --source demo --start 2026-09-29T15:00 --end 2026-09-30T10:40 [--funding]
    python -m backtest.run validate --start 2026-09-29T17:00 --end 2026-09-30T10:40
    python -m backtest.run run --source mainnet --start 2025-10-01 --end 2026-09-30 [--set exit_slippage_pct=0.3] [--param adx_threshold=30]

`validate` replays a stretch live actually traded -- same coins, live's
open book at the start, no entries while the engine was down -- and puts
the backtest's entries, take-profits and P&L next to the ledger's. Times
are UTC. Coins default to the bots table's.
"""
import argparse
import asyncio
import json
from dataclasses import asdict, fields
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Sequence, Tuple

import numpy as np
import pandas as pd
from sqlalchemy import text

from backtest.data import MINUTE_MS, fetch_funding, fetch_klines, grid_from_cache
from backtest.goal_hunter_signals import GoalHunterParams
from backtest.report import format_summary, per_period, summarize
from backtest.simulator import BacktestConfig, BacktestResult, Trade, btc_reference, simulate
from backtest.strategies import has_fast_path

RESULTS_DIR = Path(__file__).resolve().parent.parent / "backtest_results"
# Candles loaded before the start so every coin's indicators are warm by
# then (live warms up the same way; Goal Hunter needs 51, its window is 150).
WARMUP_MINUTES = 300
# No candle for ANY coin for this long means the engine was down.
DOWN_GAP_MINUTES = 10


def _ms(value: str) -> int:
    return int(datetime.fromisoformat(value).replace(tzinfo=timezone.utc).timestamp() * 1000)


def _naive(ms: int) -> datetime:
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).replace(tzinfo=None)


async def _bot_symbols() -> List[str]:
    from database.connection import AsyncSessionLocal
    async with AsyncSessionLocal() as s:
        return [r[0] for r in (await s.execute(text("SELECT symbol FROM bots ORDER BY id"))).fetchall()]


# --- Live ledger ----------------------------------------------------------------------

async def _live_context(start_ms: int, end_ms: int) -> Dict:
    """Live's book at `start_ms`, its trades in the window, its equity
    baseline and the windows the engine was down (no stored candles)."""
    from database.connection import AsyncSessionLocal
    start, end = _naive(start_ms), _naive(end_ms)
    async with AsyncSessionLocal() as s:
        seeded = (await s.execute(text("""
            SELECT symbol, side::text, size, avg_entry_price, take_profit_price, stop_loss_price, commission_paid, opened_at
            FROM positions WHERE opened_at < :start AND (closed_at IS NULL OR closed_at > :start)
        """), {"start": start})).fetchall()
        traded = (await s.execute(text("""
            SELECT symbol, side::text, size, avg_entry_price, status::text, realized_pnl, commission_paid, opened_at, closed_at
            FROM positions WHERE opened_at >= :start AND opened_at < :end ORDER BY opened_at
        """), {"start": start, "end": end})).fetchall()
        funding = (await s.execute(text(
            "SELECT COALESCE(SUM(income), 0) FROM funding_fee_events WHERE income_time >= :start AND income_time < :end"
        ), {"start": start, "end": end})).scalar()
        baseline = (await s.execute(text(
            "SELECT starting_equity FROM daily_equity_snapshots WHERE trading_day <= :d ORDER BY trading_day DESC LIMIT 1"
        ), {"d": start.date()})).scalar()
        minutes = [r[0] for r in (await s.execute(text("""
            SELECT DISTINCT date_trunc('minute', timestamp) FROM candlesticks
            WHERE interval = '1m' AND timestamp >= :start AND timestamp < :end ORDER BY 1
        """), {"start": start, "end": end})).fetchall()]

    down: List[Tuple[int, int]] = []
    edges = [start] + minutes + [end]
    for a, b in zip(edges, edges[1:]):
        if (b - a).total_seconds() >= DOWN_GAP_MINUTES * 60:
            down.append((int(a.replace(tzinfo=timezone.utc).timestamp() * 1000) + MINUTE_MS,
                         int(b.replace(tzinfo=timezone.utc).timestamp() * 1000)))
    return {"seeded": seeded, "traded": traded, "funding": float(funding or 0.0),
            "baseline": float(baseline) if baseline else 10_000.0, "down": down}


def _seed_trades(rows, start_ms: int, symbols: Sequence[str], leverage: float) -> List[Trade]:
    known = set(symbols)
    return [Trade(leverage=leverage, 
        symbol=r[0], side=1 if r[1] == "LONG" else -1, entry_time=int(r[7].replace(tzinfo=timezone.utc).timestamp() * 1000),
        entry_price=float(r[3]), qty=float(r[2]), take_profit=float(r[4]) if r[4] else float("inf"),
        stop_loss=float(r[5]) if r[5] else None, entry_fee=float(r[6] or 0.0), seeded=True,
    ) for r in rows if r[0] in known]


def compare_with_live(result: BacktestResult, live: Dict, end_ms: int, last_close: Dict[str, float],
                      tolerance_minutes: int = 3) -> Dict:
    """Side-by-side counts and P&L, and which live entries the backtest
    also made (same coin, within `tolerance_minutes`). Live positions still
    open at the end are marked at `last_close`, as the backtest's are."""
    col = {s: j for j, s in enumerate(result.symbols)}
    bt = [t for t in result.trades if not t.seeded]

    live_rows = [r for r in live["traded"] if r[0] in col]
    unmatched = {i: t for i, t in enumerate(bt)}
    matched = 0
    live_pnls = []
    live_tp_minutes = []
    for r in live_rows:
        opened = int(r[7].replace(tzinfo=timezone.utc).timestamp() * 1000)
        for i, t in list(unmatched.items()):
            if t.symbol == r[0] and abs(t.entry_time - opened) <= tolerance_minutes * MINUTE_MS:
                matched += 1
                del unmatched[i]
                break
        closed_in_window = r[4] == "CLOSED" and r[8] is not None and r[8] < _naive(end_ms)
        if closed_in_window:
            live_pnls.append(("closed", float(r[5] or 0.0) - float(r[6] or 0.0)))
            live_tp_minutes.append((r[8] - r[7]).total_seconds() / 60)
        else:
            side = 1 if r[1] == "LONG" else -1
            mark = last_close.get(r[0], float("nan"))
            live_pnls.append(("open", side * float(r[2]) * (mark - float(r[3])) - float(r[6] or 0.0)))

    def side_stats(pnls, n_entries, tp_minutes, funding):
        closed = [p for k, p in pnls if k == "closed"]
        opened = [p for k, p in pnls if k == "open" and not np.isnan(p)]
        total = sum(closed) + sum(opened) + funding
        return {
            "entries": n_entries, "closed": len(closed), "open_at_end": len(opened),
            "closed_net": sum(closed), "open_net": sum(opened), "funding": funding, "net": total,
            "per_trade": total / n_entries if n_entries else None,
            "median_minutes_to_close": float(np.median(tp_minutes)) if tp_minutes else None,
        }

    bt_pnls = [("closed" if t.exit_reason != "open" else "open", t.pnl - t.funding) for t in bt]
    bt_tp = [(t.exit_time - t.entry_time) / 60_000 for t in bt if t.exit_reason != "open"]
    return {
        "live": side_stats(live_pnls, len(live_rows), live_tp_minutes, live["funding"]),
        "backtest": side_stats(bt_pnls, len(bt), bt_tp, sum(t.funding for t in bt)),
        "matched_entries": matched,
        "entry_recall": matched / len(live_rows) if live_rows else None,
        "entry_precision": matched / len(bt) if bt else None,
        "engine_down_windows": [(_iso(a), _iso(b)) for a, b in live["down"]],
    }


def _iso(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M")


def format_comparison(c: Dict) -> str:
    def usd(v):
        return "—" if v is None else f"{'+' if v >= 0 else '−'}${abs(v):,.2f}"
    live, bt = c["live"], c["backtest"]
    rows = [
        ("Entries", live["entries"], bt["entries"]),
        ("Closed (take-profit) in window", live["closed"], bt["closed"]),
        ("Still open at the end", live["open_at_end"], bt["open_at_end"]),
        ("Closed P&L", usd(live["closed_net"]), usd(bt["closed_net"])),
        ("Open P&L at the end", usd(live["open_net"]), usd(bt["open_net"])),
        ("Funding", usd(live["funding"]), usd(bt["funding"])),
        ("Net", usd(live["net"]), usd(bt["net"])),
        ("Net per trade", usd(live["per_trade"]), usd(bt["per_trade"])),
        ("Median minutes to close", f"{live['median_minutes_to_close'] or 0:.0f}", f"{bt['median_minutes_to_close'] or 0:.0f}"),
    ]
    out = [f"{'':34}{'live':>14}{'backtest':>14}"] + [f"{a:34}{str(b):>14}{str(cc):>14}" for a, b, cc in rows]
    out.append(f"Same entries (coin, ±3 min): {c['matched_entries']} -- {c['entry_recall']:.0%} of live's, "
               f"{c['entry_precision']:.0%} of the backtest's" if c["entry_recall"] is not None and c["entry_precision"] is not None
               else "Same entries: —")
    if c["engine_down_windows"]:
        out.append("Engine down (no entries): " + ", ".join(f"{a}→{b[11:]}" for a, b in c["engine_down_windows"]))
    return "\n".join(out)


# --- Commands -------------------------------------------------------------------------

def _parse_value(value: str):
    for kind in (int, float):
        try:
            return kind(value)
        except ValueError:
            pass
    return {"true": True, "false": False, "none": None}.get(value.lower(), value)


def _config_from_sets(sets: Sequence[str], params: Sequence[str] = (), **base) -> BacktestConfig:
    if params:
        base["strategy_params"] = {k: _parse_value(v) for k, _, v in (p.partition("=") for p in params)}
    config = BacktestConfig(**base)
    types = {f.name: f.type for f in fields(BacktestConfig)}
    changes = {}
    for item in sets or ():
        key, _, value = item.partition("=")
        if key not in types:
            raise SystemExit(f"Unknown setting {key!r}. Settings: {', '.join(sorted(types))}")
        current = getattr(config, key)
        changes[key] = (value.lower() in ("1", "true", "yes")) if isinstance(current, bool) \
            else None if value.lower() == "none" else type(current or 0.0)(value)
    return config.with_(**changes)


def cmd_fetch(args) -> None:
    symbols = args.symbols or asyncio.run(_bot_symbols())
    start, end = _ms(args.start), _ms(args.end)
    counts = asyncio.run(fetch_klines(symbols, start, end, args.source))
    print(f"Candles cached for {sum(1 for v in counts.values() if v)} of {len(symbols)} coins, "
          f"{sum(counts.values()):,} in total.")
    if args.funding:
        f = asyncio.run(fetch_funding(symbols, start, end, args.source))
        print(f"Funding rates cached: {sum(f.values()):,}.")


def cmd_download(args) -> None:
    from backtest.data import download_vision, import_vision_funding, import_vision_klines
    symbols = args.symbols or asyncio.run(_bot_symbols())
    first = datetime.strptime(args.first, "%Y-%m")
    last = datetime.strptime(args.last, "%Y-%m")
    months = []
    while first <= last:
        months.append(first.strftime("%Y-%m"))
        first = first.replace(year=first.year + (first.month == 12), month=first.month % 12 + 1)
    saved = asyncio.run(download_vision(symbols, months))
    print(f"Downloaded: {saved['klines']} kline files, {saved['fundingRate']} funding files "
          f"({saved['missing']} months not published, e.g. before a coin was listed).")
    candles = sum(import_vision_klines(s) for s in symbols)
    rates = sum(import_vision_funding(s) for s in symbols)
    print(f"Cached {candles:,} candles and {rates:,} funding rates for backtests (source 'mainnet').")


def cmd_validate(args) -> None:
    start, end = _ms(args.start), _ms(args.end)

    async def inputs():
        # One event loop for both: the DB pool can't cross loops.
        return args.symbols or await _bot_symbols(), await _live_context(start, end)

    symbols, live = asyncio.run(inputs())
    grid = grid_from_cache(symbols, start, end, "demo", history_minutes=WARMUP_MINUTES)
    config = _config_from_sets(args.set, initial_equity=live["baseline"])
    result = simulate(grid, config, start_ms=start, entries_blocked_windows=live["down"],
                      initial_positions=_seed_trades(live["seeded"], start, grid.symbols, config.leverage))
    marks = pd.DataFrame(grid.close).ffill().to_numpy()[-1]
    comparison = compare_with_live(result, live, end, dict(zip(grid.symbols, marks)))
    print(format_comparison(comparison))
    print()
    print(format_summary(summarize(result)))
    _save("validate", config, summarize(result), per_period(result, "day"), comparison)


def cmd_run(args) -> None:
    symbols = args.symbols or asyncio.run(_bot_symbols())
    start, end = _ms(args.start), _ms(args.end)
    config = _config_from_sets(args.set, args.param)
    # A strategy run through its own code needs opens and volumes too.
    full = config.use_strategy_code or not has_fast_path(config.strategy_id)
    grid = grid_from_cache(symbols, start, end, args.source, history_minutes=WARMUP_MINUTES, full=full,
                           **btc_reference(config))
    result = simulate(grid, config, start_ms=start)
    summary = summarize(result)
    periods = per_period(result, args.period)
    print(format_summary(summary))
    print()
    print(f"{'period':<12}{'entries':>9}{'TPs':>7}{'net':>13}{'return':>9}{'max dd':>9}")
    for p in periods:
        print(f"{p['period']:<12}{p['entries']:>9}{p['take_profits']:>7}{p['net']:>13,.2f}{p['return_pct']:>8.2f}%{p['max_dd_pct']:>8.2f}%")
    _save("run", config, summary, periods)


def _save(kind: str, config: BacktestConfig, summary: Dict, periods: List[Dict], comparison: Dict = None) -> None:
    RESULTS_DIR.mkdir(exist_ok=True)
    path = RESULTS_DIR / f"{kind}_{datetime.now():%Y%m%d_%H%M%S}.json"
    payload = {"config": asdict(config), "summary": summary, "periods": periods}
    if comparison:
        payload["comparison"] = comparison
    path.write_text(json.dumps(payload, indent=1, default=str), encoding="utf-8")
    print(f"\nSaved {path}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Nexus backtester")
    sub = parser.add_subparsers(dest="command", required=True)

    f = sub.add_parser("fetch", help="cache candles (and funding) from Binance's public endpoints")
    f.add_argument("--source", choices=("demo", "mainnet"), default="demo")
    f.add_argument("--start", required=True)
    f.add_argument("--end", required=True)
    f.add_argument("--funding", action="store_true")
    f.add_argument("--symbols", nargs="*")
    f.set_defaults(func=cmd_fetch)

    d = sub.add_parser("download", help="download data.binance.vision monthly candles and funding, then cache them")
    d.add_argument("--first", required=True, help="first month, e.g. 2025-10")
    d.add_argument("--last", required=True, help="last month, e.g. 2026-08")
    d.add_argument("--symbols", nargs="*")
    d.set_defaults(func=cmd_download)

    v = sub.add_parser("validate", help="replay a stretch live traded and compare")
    v.add_argument("--start", required=True)
    v.add_argument("--end", required=True)
    v.add_argument("--symbols", nargs="*")
    v.add_argument("--set", nargs="*", help="override a setting, e.g. exit_slippage_pct=0.2")
    v.set_defaults(func=cmd_validate)

    r = sub.add_parser("run", help="backtest over cached candles")
    r.add_argument("--source", choices=("demo", "mainnet"), default="mainnet")
    r.add_argument("--start", required=True)
    r.add_argument("--end", required=True)
    r.add_argument("--period", choices=("day", "month"), default="month")
    r.add_argument("--symbols", nargs="*")
    r.add_argument("--set", nargs="*", help="override a setting, e.g. exit_slippage_pct=0.2 strategy_id=EMA_CROSS_V1 timeframe=15m")
    r.add_argument("--param", nargs="*", default=(), help="a strategy parameter, e.g. adx_threshold=30")
    r.set_defaults(func=cmd_run)

    args = parser.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()
