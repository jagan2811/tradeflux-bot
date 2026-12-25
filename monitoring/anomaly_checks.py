"""
Anomaly detection rules for the anomaly scanner. Every check is a pure
function of a ScanContext (a snapshot collected by anomaly_scanner.py), so
each rule is unit-testable without a database or an exchange.

A check returns zero or more Findings. A Finding's `fingerprint` identifies
the underlying issue across scans (check plus subject), which is how the
scanner tracks an anomaly from first detection to automatic resolution.
"""
import re
import statistics
from dataclasses import dataclass, field
from datetime import datetime
from typing import Callable, Dict, List, Optional, Tuple

# --- thresholds -----------------------------------------------------------
NAKED_GRACE_SECONDS = 120            # brackets are placed right after the entry fill
# A limit entry fills in pieces, and Binance can be a fill or two ahead of
# the ledger for a moment: a position this young isn't compared with Binance.
SYNC_GRACE_SECONDS = 60
STALE_CANDLE_SECONDS = 300
RETRY_STORM_WARN = 10                # failed (rejected/expired) exit orders for one position in the last hour
RETRY_STORM_CRITICAL = 50
STUCK_PENDING_SECONDS = 300
STUCK_MARKET_SECONDS = 120
FAILED_ORDERS_WARN = 10              # rejected + expired in the last hour
FAILED_ORDERS_ONGOING_SECONDS = 900  # ...with the latest this recent (still happening)
SLIPPAGE_AVG_WARN_PCT = 0.30
SLIPPAGE_WORST_WARN_PCT = 1.00       # a fill this much worse counts as a bad fill
SLIPPAGE_BAD_FILLS_WARN = 3          # ...and this many bad fills in 24h is a pattern
STALL_HOURS = 6
LOSS_RATE_WARN = 0.30                # share of losing closed trades in 24h
LOSS_RATE_MIN_TRADES = 5
MARGIN_WARN = 0.90                   # share of the margin-utilization limit
DRAWDOWN_WARN = 0.75                 # share of the daily drawdown limit
DRAWDOWN_CRITICAL = 0.90
POSITIONS_CAP_INFO = 0.90
CONCENTRATION_SHARE = 0.95
CONCENTRATION_MIN_POSITIONS = 10
HEARTBEAT_STALE_SECONDS = 30
MARKET_DATA_WARN_SECONDS = 30
MARKET_DATA_CRITICAL_SECONDS = 120
ROSTER_GRACE_SECONDS = 120           # a new bot / fresh engine gets this long to load
ROSTER_STALE_SECONDS = 120           # the engine republishes its roster every ~30s
COLD_START_WINDOW_SECONDS = 3600     # an unwarmed bot is warm from live candles after this

_EXIT_ID = re.compile(r"^NXS_EXIT_(\d+)_")
CATEGORIES = ("trading", "order", "position", "sync", "risk", "system")


@dataclass
class Finding:
    check_key: str
    fingerprint: str
    category: str
    severity: str           # critical | warning | info
    component: str
    title: str
    detail: str
    recommendation: str
    data: Dict = field(default_factory=dict)


@dataclass
class ScanContext:
    now: datetime
    live_mode: bool = False
    positions: List[Dict] = field(default_factory=list)
    open_orders: List[Dict] = field(default_factory=list)
    exit_orders_last_hour: Dict[int, int] = field(default_factory=dict)
    failed_orders_last_hour: Dict[str, int] = field(default_factory=dict)
    last_failed_order_at: Optional[datetime] = None
    fills_24h: List[Dict] = field(default_factory=list)
    closed_24h: List[Dict] = field(default_factory=list)
    entries_last_hours: int = 0
    running_bots: int = 0
    broker_ok: Optional[bool] = None          # None: no broker to ask (paper mode)
    broker_error: Optional[str] = None
    broker_positions: Dict[str, float] = field(default_factory=dict)
    broker_orders: List[Dict] = field(default_factory=list)
    # The ledger re-read straight after Binance was (see collect_context):
    # signed open quantity per symbol and the ids of open orders. The scan
    # reads the ledger first and Binance about half a second later, so a
    # trade opening or closing in between looked like a mismatch (3 Oct
    # 2026: two positions opened mid-scan were flagged "on Binance, not in
    # the ledger"). A sync finding needs both reads to disagree. None
    # without a broker read.
    ledger_after: Optional[Dict] = None
    position_status_by_id: Dict[int, str] = field(default_factory=dict)
    heartbeats: Dict[str, Optional[float]] = field(default_factory=dict)
    market_data_age_s: Optional[float] = None
    kill_switch: bool = False
    shorts_allowed: bool = True
    limits: Dict[str, float] = field(default_factory=dict)
    equity: Optional[float] = None
    baseline: Optional[float] = None
    margin_used: float = 0.0
    bots: List[Dict] = field(default_factory=list)            # id, symbol, status, created_at
    engine_roster: List[Dict] = field(default_factory=list)   # engine_bots rows
    engine_instance: Optional[str] = None
    engine_uptime_s: Optional[float] = None


def _age(ctx: ScanContext, ts: Optional[datetime]) -> Optional[float]:
    return (ctx.now - ts).total_seconds() if ts else None


def _fmt_age(seconds: Optional[float]) -> str:
    if seconds is None:
        return "never"
    if seconds < 90:
        return f"{seconds:.0f}s"
    if seconds < 5400:
        return f"{seconds / 60:.0f} min"
    return f"{seconds / 3600:.1f} h"


def _pos_component(p: Dict) -> str:
    return f"Position #{p['id']} · {p['symbol']} · bot {p['bot_id']}"


# --- sync -----------------------------------------------------------------
def _entry_filling_symbols(ctx: ScanContext) -> set:
    """Coins with an entry order still working. Each of its fills reaches
    Binance before the ledger books it -- for up to the entry's timeout
    (up to an hour), not just a position's first seconds -- so a size
    gap there is the fill in transit, not a sync problem."""
    return {o["symbol"] for o in ctx.open_orders if o.get("leg") == "ENTRY"}


def check_ledger_broker_mismatch(ctx: ScanContext) -> List[Finding]:
    out = []
    filling = _entry_filling_symbols(ctx)
    ours_by_symbol: Dict[str, float] = {}
    for p in ctx.positions:
        signed = p["size"] if p["side"] == "LONG" else -p["size"]
        ours_by_symbol[p["symbol"]] = ours_by_symbol.get(p["symbol"], 0.0) + signed
    after = (ctx.ledger_after or {}).get("position_qty")
    for p in ctx.positions:
        if p["symbol"] in filling:
            continue
        age = _age(ctx, p.get("opened_at"))
        if age is not None and age < SYNC_GRACE_SECONDS:
            continue
        real = ctx.broker_positions.get(p["symbol"], 0.0)
        ours = ours_by_symbol[p["symbol"]]
        if abs(real - ours) <= max(1e-9, abs(ours) * 1e-6):
            continue
        if after is not None and abs(real - after.get(p["symbol"], 0.0)) <= max(1e-9, abs(real) * 1e-6):
            continue  # the ledger caught up while Binance was being read
        flat = abs(real) < 1e-12
        out.append(Finding(
            "ledger_broker_mismatch", f"ledger_broker_mismatch:{p['id']}", "sync", "critical", _pos_component(p),
            "Position closed on exchange but open in ledger" if flat else "Position size differs from exchange",
            f"Ledger holds {ours:g} {p['symbol']}, Binance reports {real:g}.",
            ("The exit fill was probably missed. The trading engine books it from Binance's trade history "
             "after 3 consecutive mismatches (about 3 min); if this stays open longer, the fills don't cover the "
             "whole position -- compare the symbol's trade history on Binance with the position before closing it by hand.")
            if flat else
            "Compare the position on Binance with the ledger. A partial fill may not have been applied; "
            "check the engine log for [PARTIAL EXIT FILL] and [LEDGER MISMATCH] lines for this position.",
            {"ledger_qty": ours, "broker_qty": real, "position_id": p["id"]},
        ))
    return out


def check_untracked_broker_position(ctx: ScanContext) -> List[Finding]:
    # A working entry's first fill reaches Binance before the ledger opens
    # the position for it.
    tracked = ({p["symbol"] for p in ctx.positions} | set((ctx.ledger_after or {}).get("position_qty", {}))
               | _entry_filling_symbols(ctx))
    return [
        Finding(
            "untracked_broker_position", f"untracked_broker_position:{symbol}", "sync", "critical", f"Binance · {symbol}",
            "Exchange position with no ledger position",
            f"Binance holds {qty:g} {symbol}, but no open position in the ledger covers it.",
            "Nothing protects or manages this exposure. Close it on Binance, or find the entry order it came from "
            "(Order History) -- a crashed entry or a manual trade can leave one behind.",
            {"broker_qty": qty},
        )
        for symbol, qty in sorted(ctx.broker_positions.items())
        if symbol not in tracked and abs(qty) > 0
    ]


def check_orphan_broker_orders(ctx: ScanContext) -> List[Finding]:
    out = []
    for o in ctx.broker_orders:
        match = _EXIT_ID.match(o["client_order_id"] or "")
        if not match:
            continue
        pid = int(match.group(1))
        status = ctx.position_status_by_id.get(pid)
        if status == "OPEN":
            continue
        out.append(Finding(
            "orphan_broker_order", f"orphan_broker_order:{o['client_order_id']}", "sync", "critical",
            f"Binance order {o['client_order_id']} · {o['symbol']}",
            "Exit order still live for a closed position",
            f"{o.get('type') or 'Order'} {o['client_order_id']} rests on Binance, but position #{pid} is "
            f"{(status or 'missing').lower()}.",
            "It is reduce-only, so it can't open exposure, but it will close the NEXT position opened in this "
            "symbol at this order's price. Cancel it on Binance (Open Orders) or restart the trading engine, "
            "which cancels leftovers when it recovers a position.",
            {"position_id": pid, "position_status": status},
        ))
    return out


def check_untracked_broker_orders(ctx: ScanContext) -> List[Finding]:
    tracked = {o["client_order_id"] for o in ctx.open_orders} | set((ctx.ledger_after or {}).get("open_order_ids", ()))
    out = []
    for o in ctx.broker_orders:
        cid = o["client_order_id"] or ""
        if cid in tracked:
            continue
        match = _EXIT_ID.match(cid)
        if match and ctx.position_status_by_id.get(int(match.group(1))) != "OPEN":
            continue  # reported by check_orphan_broker_orders
        out.append(Finding(
            "untracked_broker_order", f"untracked_broker_order:{cid or o.get('order_id')}", "sync", "warning",
            f"Binance order {cid or o.get('order_id')} · {o['symbol']}",
            "Live exchange order the ledger doesn't track as open",
            f"{o.get('type') or 'Order'} {cid or '(no client id)'} is open on Binance but not open in the ledger.",
            "If it belongs to an open position, the ledger may have marked it expired while it was still live; "
            "it will still act when triggered. Otherwise it was placed outside the bot -- cancel it on Binance "
            "if it isn't intended.",
            {"client_order_id": cid},
        ))
    return out


def check_broker_unreachable(ctx: ScanContext) -> List[Finding]:
    if ctx.broker_ok is not False:
        return []
    return [Finding(
        "broker_unreachable", "broker_unreachable", "sync", "warning", "Binance REST API",
        "Exchange state could not be read",
        f"Positions and open orders couldn't be fetched from Binance: {ctx.broker_error or 'unknown error'}. "
        "Exchange sync checks were skipped this scan.",
        "Check network access and the API key's permissions. If it persists, the risk checks fall back to the "
        "local ledger, which can drift from the real account.",
    )]


# --- position ---------------------------------------------------------------
def check_naked_positions(ctx: ScanContext) -> List[Finding]:
    legs_by_position: Dict[int, set] = {}
    for o in ctx.open_orders:
        if o.get("position_id") and o.get("leg") in ("TP", "SL"):
            legs_by_position.setdefault(o["position_id"], set()).add(o["leg"])
    out = []
    for p in ctx.positions:
        age = _age(ctx, p.get("opened_at"))
        if age is not None and age < NAKED_GRACE_SECONDS:
            continue
        expected = {"TP", "SL"} if p.get("stop_loss_enabled", True) else {"TP"}
        missing = sorted(expected - legs_by_position.get(p["id"], set()))
        if not missing:
            continue
        names = " and ".join("take-profit" if m == "TP" else "stop-loss" for m in missing)
        out.append(Finding(
            "naked_position", f"naked_position:{p['id']}:{'+'.join(missing)}", "position", "critical",
            _pos_component(p), f"Open position without a {names}",
            f"No live {names} order is on file for this {p['side']} {p['size']:g} {p['symbol']} position "
            f"(open for {_fmt_age(age)}).",
            "The naked-position guard re-arms missing legs every minute; if this persists, the placement keeps "
            "failing -- check the engine log for [BRACKET RETRY] / -2021 errors, and compare with the Binance "
            "position (it may already be closed there).",
            {"missing": missing, "position_id": p["id"]},
        ))
    return out


def check_stale_mark_price(ctx: ScanContext) -> List[Finding]:
    stale = [p for p in ctx.positions if p.get("candle_age_s") is None or p["candle_age_s"] > STALE_CANDLE_SECONDS]
    if not stale:
        return []
    symbols = sorted({p["symbol"] for p in stale})
    return [Finding(
        "stale_mark_price", "stale_mark_price", "position", "warning", f"Candles · {len(symbols)} symbol(s)",
        "Open positions valued on stale prices",
        f"No 1-minute candle in over {_fmt_age(STALE_CANDLE_SECONDS)} for: {', '.join(symbols)}.",
        "Unrealized P/L, equity and the drawdown check use these prices. Check that the trading engine is "
        "subscribed to these symbols and its market-data stream is connected.",
        {"symbols": symbols},
    )]


# --- order --------------------------------------------------------------------
def check_bracket_retry_storm(ctx: ScanContext) -> List[Finding]:
    by_id = {p["id"]: p for p in ctx.positions}
    out = []
    for pid, count in sorted(ctx.exit_orders_last_hour.items()):
        if count < RETRY_STORM_WARN or pid not in by_id:
            continue
        p = by_id[pid]
        out.append(Finding(
            "bracket_retry_storm", f"bracket_retry_storm:{pid}", "order",
            "critical" if count >= RETRY_STORM_CRITICAL else "warning", _pos_component(p),
            "Exit orders failing repeatedly",
            f"{count} exit orders for this position were rejected or expired in the last hour.",
            "Repeated re-placement usually means the position is already closed on Binance (see any ledger "
            "mismatch for it) or the price has moved past the take-profit so every attempt is rejected. "
            "Check Order History for this position's orders and their rejection reasons.",
            {"orders_last_hour": count, "position_id": pid},
        ))
    return out


def check_stuck_orders(ctx: ScanContext) -> List[Finding]:
    out = []
    for o in ctx.open_orders:
        age = _age(ctx, o.get("created_at"))
        if age is None:
            continue
        if o["status"] == "PENDING_NEW" and age > STUCK_PENDING_SECONDS:
            kind, limit = "never confirmed by the exchange", STUCK_PENDING_SECONDS
        elif o["status"] == "NEW" and o.get("order_type") == "MARKET" and age > STUCK_MARKET_SECONDS:
            kind, limit = "a market order that hasn't filled", STUCK_MARKET_SECONDS
        else:
            continue
        out.append(Finding(
            "stuck_order", f"stuck_order:{o['client_order_id']}", "order", "warning",
            f"Order {o['client_order_id']} · {o['symbol']}", "Order stuck without a final state",
            f"{o['client_order_id']} is {o['status']} after {_fmt_age(age)} -- {kind} (limit {_fmt_age(limit)}).",
            "The engine's reconciliation should have resolved it. If the engine is running, check its log for "
            "reconciliation errors on this order; look it up on Binance to see its real state.",
            {"status": o["status"], "age_seconds": age},
        ))
    return out


def check_unconfirmed_acked_orders(ctx: ScanContext) -> List[Finding]:
    flagged = [o for o in ctx.open_orders if "kept open" in (o.get("review_reason") or "")]
    if not flagged:
        return []
    ids = [o["client_order_id"] for o in flagged]
    return [Finding(
        "unconfirmed_acked_order", "unconfirmed_acked_order", "order", "info", f"{len(ids)} order(s)",
        "Acknowledged orders the exchange lookup can't find",
        f"Binance accepted these orders but its order lookup keeps answering 'not found': {', '.join(ids[:8])}"
        + (" ..." if len(ids) > 8 else "") + ".",
        "They're kept open on purpose (expiring them once caused missed fills). Confirm on Binance's Open "
        "Orders that they're still resting; a position that closed is booked automatically.",
        {"client_order_ids": ids},
    )]


def check_failed_order_spike(ctx: ScanContext) -> List[Finding]:
    rejected = ctx.failed_orders_last_hour.get("REJECTED", 0)
    expired = ctx.failed_orders_last_hour.get("EXPIRED", 0)
    if rejected + expired < FAILED_ORDERS_WARN:
        return []
    # Only while it's still happening: a burst that already stopped (its
    # cause fixed) would otherwise keep this open for up to an hour.
    latest_age = _age(ctx, ctx.last_failed_order_at)
    if latest_age is None or latest_age > FAILED_ORDERS_ONGOING_SECONDS:
        return []
    return [Finding(
        "failed_order_spike", "failed_order_spike", "order", "warning", "Order pipeline",
        "Many orders rejected or expired",
        f"{rejected} rejected and {expired} expired orders in the last hour, the latest {_fmt_age(latest_age)} ago.",
        "Open Order History, filter by Rejected/Expired and hover the status for the exchange's reason -- "
        "a single position retrying (see retry anomalies) or a filter/permission problem are the usual causes.",
        {"rejected": rejected, "expired": expired},
    )]


# --- trading ------------------------------------------------------------------
def check_high_slippage(ctx: ScanContext) -> List[Finding]:
    slips = []
    for f in ctx.fills_24h:
        if not f.get("expected") or not f.get("fill_price"):
            continue
        move = (f["fill_price"] - f["expected"]) / f["expected"] * 100.0
        slips.append((move if f["side"] == "BUY" else -move, f))
    if not slips:
        return []
    avg = statistics.fmean(s for s, _ in slips)
    worst, worst_fill = max(slips, key=lambda s: s[0])
    bad = sum(1 for s, _ in slips if s >= SLIPPAGE_WORST_WARN_PCT)
    # One outlier fill among hundreds isn't a pattern worth an alert (Order
    # History's Execution Quality shows it); a high average or repeated bad
    # fills is.
    if avg < SLIPPAGE_AVG_WARN_PCT and bad < SLIPPAGE_BAD_FILLS_WARN:
        return []
    return [Finding(
        "high_slippage", "high_slippage", "trading", "warning", f"Executions · {len(slips)} fills (24h)",
        "Fills much worse than expected prices",
        f"Average slippage {avg:+.2f}% over {len(slips)} fills in 24h; {bad} fill(s) at least "
        f"{SLIPPAGE_WORST_WARN_PCT:.0f}% worse, worst {worst:+.2f}% ({worst_fill['symbol']} #{worst_fill['id']}).",
        "Market entries on thin books pay the spread. Consider limit entries, skipping low-liquidity pairs, "
        "or a smaller size on the worst symbols (Order History → Execution Quality).",
        {"avg_pct": avg, "worst_pct": worst, "bad_fills": bad, "worst_order_id": worst_fill["id"]},
    )]


def check_trading_stalled(ctx: ScanContext) -> List[Finding]:
    if ctx.kill_switch or ctx.running_bots == 0 or ctx.entries_last_hours > 0:
        return []
    engine_age = ctx.heartbeats.get("trading_engine")
    if engine_age is None or engine_age > HEARTBEAT_STALE_SECONDS:
        return []  # the engine being down is its own finding
    return [Finding(
        "trading_stalled", "trading_stalled", "trading", "info", f"{ctx.running_bots} running bots",
        "No new positions recently",
        f"No position has been opened in the last {STALL_HOURS} hours although {ctx.running_bots} bots are running "
        "and the engine is up.",
        "Could be quiet markets. Otherwise check Live Signals (signals being skipped?), the minimum signal "
        "confidence and the position/margin caps on the Risk page.",
        {"hours": STALL_HOURS},
    )]


def check_loss_cluster(ctx: ScanContext) -> List[Finding]:
    trades = ctx.closed_24h
    if len(trades) < LOSS_RATE_MIN_TRADES:
        return []
    losers = [t for t in trades if t["net_pnl"] <= 0]
    rate = len(losers) / len(trades)
    if rate < LOSS_RATE_WARN:
        return []
    return [Finding(
        "loss_cluster", "loss_cluster", "trading", "warning", f"Closed trades · 24h",
        "Unusually many losing trades",
        f"{len(losers)} of {len(trades)} trades closed in the last 24h lost money after fees "
        f"({rate * 100:.0f}%, total {sum(t['net_pnl'] for t in losers):+.2f}).",
        "Check Trading Analytics for the pairs and hours involved -- a regime change can break a strategy's "
        "assumptions. Pause the worst bots in Bot Center if it continues.",
        {"losers": len(losers), "trades": len(trades), "loss_rate": rate},
    )]


# --- risk -----------------------------------------------------------------------
def check_kill_switch(ctx: ScanContext) -> List[Finding]:
    if not ctx.kill_switch:
        return []
    return [Finding(
        "kill_switch_active", "kill_switch_active", "risk", "critical", "Kill switch",
        "Emergency kill switch is active",
        "Trading is halted and positions were flattened. It trips automatically when the daily drawdown "
        "limit is breached, or when triggered from the dashboard.",
        "Review the cause in Logs, then reset it from the header's Emergency Stop control once it's safe.",
    )]


def check_margin_near_limit(ctx: ScanContext) -> List[Finding]:
    limit = ctx.limits.get("max_aggregate_notional_pct")
    if not limit or not ctx.equity:
        return []
    used = ctx.margin_used / ctx.equity
    if used < limit * MARGIN_WARN:
        return []
    return [Finding(
        "margin_near_limit", "margin_near_limit", "risk", "critical" if used >= limit else "warning",
        "Risk · margin utilization", "Margin use near its limit",
        f"Margin in use is {used * 100:.1f}% of equity (${ctx.margin_used:,.2f} of ${ctx.equity:,.2f}); "
        f"the limit is {limit * 100:.0f}%.",
        "New entries are blocked once the limit is reached. Raise Max Margin Utilization on the Risk page if "
        "that's intended, or reduce the number of bots.",
        {"used_pct": used * 100, "limit_pct": limit * 100},
    )]


def check_drawdown_near_limit(ctx: ScanContext) -> List[Finding]:
    limit = ctx.limits.get("max_daily_drawdown_pct")
    if not limit or not ctx.equity or not ctx.baseline:
        return []
    drawdown = (ctx.baseline - ctx.equity) / ctx.baseline
    if drawdown < limit * DRAWDOWN_WARN:
        return []
    return [Finding(
        "drawdown_near_limit", "drawdown_near_limit", "risk",
        "critical" if drawdown >= limit * DRAWDOWN_CRITICAL else "warning", "Risk · daily drawdown",
        "Daily drawdown approaching the kill switch",
        f"Equity is down {drawdown * 100:.2f}% from today's start (${ctx.baseline:,.2f} → ${ctx.equity:,.2f}); "
        f"the kill switch trips at {limit * 100:.0f}%.",
        "Consider pausing bots or tightening stops before the kill switch flattens everything.",
        {"drawdown_pct": drawdown * 100, "limit_pct": limit * 100},
    )]


def check_positions_near_cap(ctx: ScanContext) -> List[Finding]:
    cap = ctx.limits.get("max_concurrent_positions")
    if not cap or len(ctx.positions) < cap * POSITIONS_CAP_INFO:
        return []
    return [Finding(
        "positions_near_cap", "positions_near_cap", "risk", "info", "Risk · concurrent positions",
        "Open positions near the cap",
        f"{len(ctx.positions)} positions are open; the cap is {cap:.0f}.",
        "New signals are skipped at the cap. Raise Max Concurrent Trades on the Risk page if needed.",
        {"open": len(ctx.positions), "cap": cap},
    )]


def check_directional_concentration(ctx: ScanContext) -> List[Finding]:
    # With shorts disabled (system_flags.allow_short_positions) a long-only
    # book is the configuration, not an anomaly.
    if not ctx.shorts_allowed or len(ctx.positions) < CONCENTRATION_MIN_POSITIONS:
        return []
    value = {"LONG": 0.0, "SHORT": 0.0}
    for p in ctx.positions:
        value[p["side"]] += p["size"] * (p.get("mark") or p["entry"])
    total = value["LONG"] + value["SHORT"]
    if not total:
        return []
    side, share = max(((s, v / total) for s, v in value.items()), key=lambda x: x[1])
    if share < CONCENTRATION_SHARE:
        return []
    return [Finding(
        "directional_concentration", "directional_concentration", "risk", "info",
        f"Portfolio · {len(ctx.positions)} positions", f"Portfolio almost entirely {side.lower()}",
        f"{share * 100:.0f}% of open exposure (${total:,.0f}) is {side.lower()}.",
        "A broad market move hits every position at once. Fine if intended; otherwise allow the opposite "
        "side or cap per-direction exposure.",
        {"side": side, "share": share, "exposure": total},
    )]


# --- system -----------------------------------------------------------------------
def check_engine_heartbeats(ctx: ScanContext) -> List[Finding]:
    out = []
    for name, label in (("trading_engine", "Trading engine"), ("monitor_loop", "Monitor loop")):
        age = ctx.heartbeats.get(name)
        if age is not None and age <= HEARTBEAT_STALE_SECONDS:
            continue
        out.append(Finding(
            "engine_down", f"engine_down:{name}", "system", "critical", label, f"{label} is not running",
            f"Last heartbeat {_fmt_age(age)} ago." if age is not None else "No heartbeat on record.",
            f"Restart it (python -m apps.worker.{name}). While it's down "
            + ("no signals are traded and no orders are reconciled." if name == "trading_engine"
               else "the drawdown kill switch isn't being checked."),
            {"heartbeat_age_seconds": age},
        ))
    return out


def check_market_data(ctx: ScanContext) -> List[Finding]:
    age = ctx.market_data_age_s
    if age is not None and age <= MARKET_DATA_WARN_SECONDS:
        return []
    return [Finding(
        "market_data_stale", "market_data_stale", "system",
        "critical" if age is None or age > MARKET_DATA_CRITICAL_SECONDS else "warning", "Market data stream",
        "Live prices are stale", f"Newest live tick is {_fmt_age(age)} old.",
        "The trading engine's market-data WebSocket may be disconnected. Check its log for reconnect errors, "
        "or restart the engine.",
        {"age_seconds": age},
    )]


def _engine_up(ctx: ScanContext) -> bool:
    age = ctx.heartbeats.get("trading_engine")
    return age is not None and age <= HEARTBEAT_STALE_SECONDS  # down is engine_down's finding


def _current_roster(ctx: ScanContext) -> Optional[Dict[int, Dict]]:
    """The running engine's loaded bots, or None when it hasn't reported
    (rows left by a previous engine run don't count)."""
    rows = [r for r in ctx.engine_roster if ctx.engine_instance and r["instance_id"] == ctx.engine_instance]
    return {r["bot_id"]: r for r in rows} if rows else None


def _bot_list(bots: List[Dict], limit: int = 8) -> str:
    names = [f"{b['symbol']} (#{b['id']})" for b in bots[:limit]]
    return ", ".join(names) + (f" and {len(bots) - limit} more" if len(bots) > limit else "")


def _plural(n: int, one: str, many: str) -> str:
    return one if n == 1 else many


def check_engine_roster_unreported(ctx: ScanContext) -> List[Finding]:
    if not _engine_up(ctx) or not ctx.bots:
        return []
    roster = _current_roster(ctx)
    if roster is None:
        if ctx.engine_uptime_s is not None and ctx.engine_uptime_s < ROSTER_GRACE_SECONDS:
            return []  # still starting up / warming
        # An engine that loaded no bots publishes an empty roster, which looks
        # the same as one that publishes nothing -- and that's the dangerous
        # case: every bot skipped (e.g. an unknown strategy) while Bot Center
        # shows them Running. So this is critical when any bot is Running.
        running = sum(1 for b in ctx.bots if str(b.get("status") or "").lower() == "running")
        return [Finding(
            "engine_roster_unreported", "engine_roster_unreported", "system", "critical" if running else "warning",
            "Trading engine · bot roster",
            "Trading engine has none of the bots loaded",
            f"The engine is running but reports none of the {len(ctx.bots)} bots as loaded"
            + (f" ({running} show Running)" if running else "")
            + ", so none of them is being evaluated. Either every bot failed to load, or the engine isn't "
            "publishing its bot list.",
            "Check the trading engine log for 'unknown strategy_id' or 'could not be built' lines (a bot "
            "the engine can't build); if there are none, restart the trading engine.",
            {"bots": len(ctx.bots), "running": running},
        )]
    age = min((ctx.now - r["reported_at"]).total_seconds() for r in roster.values())
    if age <= ROSTER_STALE_SECONDS:
        return []
    return [Finding(
        "engine_roster_unreported", "engine_roster_unreported", "system", "warning", "Trading engine · bot roster",
        "Trading engine stopped refreshing its bot list",
        f"The engine's loaded-bot list was last refreshed {_fmt_age(age)} ago (normally every 30s), so bots "
        "created, deleted or edited since then may not have been picked up.",
        "Check the trading engine log for 'Bot roster reload failed' errors, then restart the engine.",
        {"age_seconds": age},
    )]


def check_bot_not_loaded(ctx: ScanContext) -> List[Finding]:
    if not _engine_up(ctx):
        return []
    roster = _current_roster(ctx)
    if roster is None:
        return []  # engine_roster_unreported covers this
    missing = [
        b for b in ctx.bots
        if b["id"] not in roster and (_age(ctx, b["created_at"]) or 0) > ROSTER_GRACE_SECONDS
    ]
    if not missing:
        return []
    running = [b for b in missing if str(b.get("status") or "").lower() == "running"]
    n = len(missing)
    return [Finding(
        "bot_not_loaded", "bot_not_loaded", "trading", "critical" if running else "warning",
        f"{n} {_plural(n, 'bot', 'bots')}",
        f"{n} {_plural(n, 'bot', 'bots')} not loaded by the trading engine",
        f"{_bot_list(missing)} {_plural(n, 'exists', 'exist')} in Bot Center but the engine isn't evaluating "
        f"{_plural(n, 'it', 'them')}"
        + (f" -- {len(running)} {_plural(len(running), 'shows', 'show')} \"Running\" yet can never produce a signal."
           if running else "."),
        "The engine reloads bots every 30s, so this usually means the bot failed to build (unknown strategy or "
        "bad parameters -- see the engine log) or the reload is failing. Restart the trading engine if it persists.",
        {"bot_ids": [b["id"] for b in missing], "running": len(running)},
    )]


def check_deleted_bot_loaded(ctx: ScanContext) -> List[Finding]:
    if not _engine_up(ctx):
        return []
    roster = _current_roster(ctx)
    if roster is None:
        return []
    existing = {b["id"] for b in ctx.bots}
    ghosts = [
        {"id": bot_id, "symbol": r["symbol"]} for bot_id, r in sorted(roster.items())
        if bot_id not in existing
    ]
    if not ghosts:
        return []
    n = len(ghosts)
    return [Finding(
        "deleted_bot_loaded", "deleted_bot_loaded", "trading", "warning",
        f"{n} deleted {_plural(n, 'bot', 'bots')}",
        "Trading engine still running deleted bots",
        f"{_bot_list(ghosts)} no longer {_plural(n, 'exists', 'exist')} but the engine is still evaluating "
        f"{_plural(n, 'it', 'them')} and could open positions for {_plural(n, 'it', 'them')}.",
        "The engine drops deleted bots within 30s, so this means its reload is failing. Restart the trading engine.",
        {"bot_ids": [g["id"] for g in ghosts]},
    )]


def check_bot_cold_start(ctx: ScanContext) -> List[Finding]:
    if not _engine_up(ctx):
        return []
    roster = _current_roster(ctx)
    if roster is None:
        return []
    by_id = {b["id"]: b for b in ctx.bots}
    cold = [
        by_id[bot_id] for bot_id, r in sorted(roster.items())
        if not r["warmed"] and bot_id in by_id
        and (_age(ctx, r["loaded_at"]) or 0) < COLD_START_WINDOW_SECONDS
    ]
    if not cold:
        return []
    n = len(cold)
    return [Finding(
        "bot_cold_start", "bot_cold_start", "trading", "info",
        f"{n} {_plural(n, 'bot', 'bots')}",
        "Bots warming up on live candles",
        f"Recent candles couldn't be loaded for {_bot_list(cold)}, so {_plural(n, 'it', 'they')} won't signal "
        "until enough live 1-minute candles arrive (up to ~50 minutes for Goal Hunter).",
        "Usually a temporary Binance REST hiccup that clears on its own. If it persists, check the engine log "
        "for 'Kline warm-up fetch' warnings.",
        {"bot_ids": [b["id"] for b in cold]},
    )]


# (key, category, needs_broker, check)
CHECKS: List[Tuple[str, str, bool, Callable[[ScanContext], List[Finding]]]] = [
    ("ledger_broker_mismatch", "sync", True, check_ledger_broker_mismatch),
    ("untracked_broker_position", "sync", True, check_untracked_broker_position),
    ("orphan_broker_order", "sync", True, check_orphan_broker_orders),
    ("untracked_broker_order", "sync", True, check_untracked_broker_orders),
    ("broker_unreachable", "sync", False, check_broker_unreachable),
    ("naked_position", "position", False, check_naked_positions),
    ("stale_mark_price", "position", False, check_stale_mark_price),
    ("bracket_retry_storm", "order", False, check_bracket_retry_storm),
    ("stuck_order", "order", False, check_stuck_orders),
    ("unconfirmed_acked_order", "order", False, check_unconfirmed_acked_orders),
    ("failed_order_spike", "order", False, check_failed_order_spike),
    ("high_slippage", "trading", False, check_high_slippage),
    ("trading_stalled", "trading", False, check_trading_stalled),
    ("loss_cluster", "trading", False, check_loss_cluster),
    ("kill_switch_active", "risk", False, check_kill_switch),
    ("margin_near_limit", "risk", False, check_margin_near_limit),
    ("drawdown_near_limit", "risk", False, check_drawdown_near_limit),
    ("positions_near_cap", "risk", False, check_positions_near_cap),
    ("directional_concentration", "risk", False, check_directional_concentration),
    ("engine_down", "system", False, check_engine_heartbeats),
    ("market_data_stale", "system", False, check_market_data),
    ("engine_roster_unreported", "system", False, check_engine_roster_unreported),
    ("bot_not_loaded", "trading", False, check_bot_not_loaded),
    ("deleted_bot_loaded", "trading", False, check_deleted_bot_loaded),
    ("bot_cold_start", "trading", False, check_bot_cold_start),
]


def run_checks(ctx: ScanContext) -> Tuple[List[Finding], List[str], List[str], List[str]]:
    """
    Runs every check. Returns (findings, checks_ran, checks_failed,
    checks_skipped). Exchange checks are skipped when the broker couldn't be
    read (or there is none); a check that raises is recorded as failed --
    in both cases the scanner leaves that check's open anomalies untouched
    rather than wrongly resolving them.
    """
    findings: List[Finding] = []
    ran, failed, skipped = [], [], []
    for key, _category, needs_broker, check in CHECKS:
        if needs_broker and not ctx.broker_ok:
            skipped.append(key)
            continue
        try:
            findings.extend(check(ctx))
            ran.append(key)
        except Exception:
            failed.append(key)
    return findings, ran, failed, skipped
