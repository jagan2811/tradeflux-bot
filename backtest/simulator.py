"""
The portfolio, minute by minute: a strategy's entries run through live's
gates, sizing and exits over a MinuteGrid.

Each minute, in this order:
  1. Resting exits fill on that minute's range: a stop when the low
     reaches it (high for a short), a take-profit when the high does. If
     one candle touches both, the stop fills -- a candle can't tell which
     came first, so the unfavourable reading is taken. A position past
     max_hold_minutes closes at the minute's close.
  2. Funding is paid or received at each coin's funding times.
  3. The account is marked at the close. Daily drawdown protection (from the
     UTC day's starting or peak equity) either closes everything, as live's
     monitor_loop does, or holds positions -- new entries wait for the next
     UTC day either way. A max daily loss in dollars also stops new entries.
     At or below maintenance margin the exchange liquidates everything.
     A trailing stop ratchets on the close (live polls it every 15 s).
  4. Candles closing this minute at the strategy's timeframe become
     entries if the coin is flat and they pass live's gates
     (OrderManager.submit_entry, RiskEngine): confidence, shorts,
     concurrent positions, per-order and aggregate notional caps, free
     margin, and the drawdown / daily loss checks -- plus, when set, the
     correlated-exposure rules (risk/exposure_rules.py): a cap on
     BTC-weighted exposure and a pause on new longs after a sharp BTC drop.

Fills: an entry fills at the signal candle's close moved against it by
entry_slippage_pct; take-profits and stops at their trigger moved against
them by exit_slippage_pct (a stop fills past its trigger); close-alls at the
close by close_all_slippage_pct. Defaults are averages measured from live
fills on 30 Sep 2026. Fees: fee_pct of notional per side -- every order the
bot sends is a market order, so the taker rate (0.04% measured live).

Limit orders (entry_order / take_profit_order = "limit"; live sends market
orders today): a limit entry rests at the signal close (less
limit_offset_pct) from the next minute for limit_timeout_minutes, holding
its slot, notional and margin meanwhile, and fills at its price with the
maker fee only when a candle trades through it (low below a long's limit) --
touching isn't enough without limit_fill_on_touch, since the order's place
in the queue is unknown. Unfilled, it's cancelled; drawdown protection and
the daily loss stop cancel it too. A limit take-profit fills at its price
with the maker fee by the same trade-through rule; stops stay market orders.

Exit levels come from risk/position_rules.compute_exit_levels, the same
function live uses; the trailing ratchet from compute_trailing_stop_update.

While the engine was down (`entries_blocked_windows`) there are no entries
and no drawdown close-all, but resting take-profits and stops still fill.
Nothing here places orders or touches live state.
"""
import math
from dataclasses import dataclass, field, replace
from typing import Callable, Dict, List, Optional, Sequence, Tuple

import numpy as np
import pandas as pd

from backtest.data import MINUTE_MS, TIMEFRAMES, BarView, MinuteGrid, resample
from backtest.goal_hunter_signals import GoalHunterParams, Signals
from backtest.strategies import Candidate, make_source
from core.config.settings import MAX_LEVERAGE, PER_ORDER_REFERENCE_LEVERAGE
from risk.position_rules import (
    STRATEGY_CAPITAL_ENVELOPE_PCT,
    compute_dynamic_investment_amount,
    compute_exit_levels,
    compute_trailing_stop_update,
)
from risk.exposure_rules import btc_move_blocks, btc_weighted_exposure, exposure_cap_allows, rolling_betas

DAY_MS = 86_400_000

SIZING_MODES = ("live", "fixed_notional", "fixed_margin", "percent_equity", "risk_per_trade")
TAKE_PROFIT_MODES = ("strategy", "fixed", "off")
STOP_LOSS_MODES = ("off", "strategy", "fixed")
DRAWDOWN_POLICIES = ("close_all", "hold")
DRAWDOWN_BASES = ("day_start", "day_peak")
ORDER_TYPES = ("market", "limit")


class BacktestCancelled(Exception):
    pass


@dataclass(frozen=True)
class BacktestConfig:
    """Defaults are the live settings on 30 Sep 2026 (system_settings,
    system_flags and bot_configs)."""
    strategy_id: str = "GOAL_HUNTER_V1"
    strategy_params: Dict = field(default_factory=dict)
    timeframe: str = "1m"
    initial_equity: float = 10_000.0
    leverage: float = 20.0
    # Sizing. live: Dynamic Position Sizing (the aggregate margin budget split
    # across max_concurrent_positions). fixed_notional: position value in $.
    # fixed_margin: $ of margin x leverage. percent_equity: % of free margin
    # x leverage. risk_per_trade: % of equity lost if the stop fills.
    sizing_mode: str = "live"
    sizing_value: float = 0.0
    max_concurrent_positions: int = 50
    max_aggregate_notional_pct: float = 0.05      # x reference leverage x day's equity
    max_notional_per_order_pct: float = 0.05
    reference_leverage: float = MAX_LEVERAGE
    min_confidence: float = 0.80
    allow_shorts: bool = False
    fee_pct: float = 0.04
    entry_slippage_pct: float = 0.11
    exit_slippage_pct: float = 0.14
    close_all_slippage_pct: float = 0.15
    maintenance_margin_pct: float = 1.0           # % of notional (a conservative flat rate)
    take_profit_mode: str = "strategy"            # the strategy's level, else take_profit_pct
    take_profit_pct: float = 1.0
    stop_loss_mode: str = "off"
    stop_loss_pct: float = 0.5
    trailing_stop: bool = False
    trailing_activation_pct: float = 1.0
    trailing_distance_pct: float = 0.5
    daily_drawdown_enabled: bool = True
    max_daily_drawdown_pct: float = 0.10          # fraction
    drawdown_policy: str = "close_all"
    drawdown_basis: str = "day_start"
    max_daily_loss_usd: Optional[float] = None
    max_hold_minutes: Optional[int] = None
    use_strategy_code: bool = False               # skip the fast path even where one exists
    # Order types (see the module docstring); market everywhere, as live today.
    entry_order: str = "market"                   # market | limit
    limit_offset_pct: float = 0.0                 # a long's limit this far below the signal close
    limit_timeout_minutes: int = 5
    limit_fill_on_touch: bool = False             # default: a candle must trade through the limit
    take_profit_order: str = "market"             # market | limit
    maker_fee_pct: float = 0.02
    # Correlated exposure (risk/exposure_rules.py); None = off, as live today.
    # The cap is on |sum of side x notional x beta to BTC|, as % of the UTC
    # day's starting equity (live's caps use the same basis).
    max_btc_exposure_pct: Optional[float] = None
    beta_lookback_hours: int = 720                # 30 days of hourly returns
    btc_drop_pause_pct: Optional[float] = None    # no new longs while BTC is down this much...
    btc_drop_window_minutes: int = 60             # ...over this many minutes

    @property
    def needs_btc(self) -> bool:
        return self.max_btc_exposure_pct is not None or self.btc_drop_pause_pct is not None

    def with_(self, **changes) -> "BacktestConfig":
        return replace(self, **changes)

    def validate(self) -> List[str]:
        """Problems with this configuration, in words; empty when it can run."""
        problems = []
        if self.timeframe not in TIMEFRAMES:
            problems.append(f"Timeframe must be one of {', '.join(TIMEFRAMES)}.")
        if self.initial_equity <= 0:
            problems.append("Initial investment must be above zero.")
        if not 1 <= self.leverage <= 125:
            problems.append("Leverage must be between 1x and 125x.")
        if self.sizing_mode not in SIZING_MODES:
            problems.append(f"Sizing mode must be one of {', '.join(SIZING_MODES)}.")
        elif self.sizing_mode != "live" and self.sizing_value <= 0:
            problems.append("Investment per trade must be above zero.")
        if self.sizing_mode in ("percent_equity", "risk_per_trade") and self.sizing_value > 100:
            problems.append("A percentage per trade can't be over 100%.")
        if self.sizing_mode == "risk_per_trade" and self.stop_loss_mode == "off":
            problems.append("Risk per trade needs a stop-loss: the risk is the distance to the stop.")
        if self.max_concurrent_positions < 1:
            problems.append("Maximum concurrent positions must be at least 1.")
        if self.take_profit_mode not in TAKE_PROFIT_MODES:
            problems.append(f"Take-profit must be one of {', '.join(TAKE_PROFIT_MODES)}.")
        if self.stop_loss_mode not in STOP_LOSS_MODES:
            problems.append(f"Stop-loss must be one of {', '.join(STOP_LOSS_MODES)}.")
        if self.take_profit_mode == "fixed" and self.take_profit_pct <= 0:
            problems.append("Take-profit % must be above zero.")
        if self.stop_loss_mode == "fixed" and self.stop_loss_pct <= 0:
            problems.append("Stop-loss % must be above zero.")
        if self.trailing_stop and self.stop_loss_mode == "off":
            problems.append("A trailing stop needs the stop-loss on: it ratchets the stop.")
        if self.trailing_stop and (self.trailing_distance_pct <= 0 or self.trailing_activation_pct < 0):
            problems.append("Trailing distance must be above zero and activation zero or more.")
        if self.daily_drawdown_enabled and not 0 < self.max_daily_drawdown_pct < 1:
            problems.append("Daily drawdown limit must be between 0% and 100%.")
        if self.drawdown_policy not in DRAWDOWN_POLICIES or self.drawdown_basis not in DRAWDOWN_BASES:
            problems.append("Unknown drawdown policy or basis.")
        if self.max_daily_loss_usd is not None and self.max_daily_loss_usd <= 0:
            problems.append("Max daily loss must be above zero.")
        if self.max_hold_minutes is not None and self.max_hold_minutes < 1:
            problems.append("Max holding time must be at least a minute.")
        for name in ("fee_pct", "entry_slippage_pct", "exit_slippage_pct", "close_all_slippage_pct"):
            if not 0 <= getattr(self, name) < 5:
                problems.append(f"{name.replace('_pct', '').replace('_', ' ').capitalize()} must be between 0% and 5%.")
        if self.entry_order not in ORDER_TYPES or self.take_profit_order not in ORDER_TYPES:
            problems.append(f"Order types must be one of {', '.join(ORDER_TYPES)}.")
        if not 0 <= self.limit_offset_pct < 5:
            problems.append("Limit offset must be between 0% and 5%.")
        if not 1 <= self.limit_timeout_minutes <= 1440:
            problems.append("A limit entry must wait between 1 minute and a day.")
        if not -0.1 <= self.maker_fee_pct < 5:
            problems.append("Maker fee must be between -0.1% (a rebate) and 5%.")
        if self.max_btc_exposure_pct is not None and self.max_btc_exposure_pct <= 0:
            problems.append("The BTC-weighted exposure cap must be above zero.")
        if not 24 <= self.beta_lookback_hours <= 24 * 365:
            problems.append("Beta lookback must be between 24 hours and a year.")
        if self.btc_drop_pause_pct is not None and self.btc_drop_pause_pct <= 0:
            problems.append("The BTC drop that pauses longs must be above zero.")
        if not 1 <= self.btc_drop_window_minutes <= 1440:
            problems.append("The BTC drop window must be between 1 minute and a day.")
        if self.take_profit_mode == "off" and self.stop_loss_mode == "off" and self.max_hold_minutes is None:
            problems.append("With take-profit and stop-loss both off and no time limit, no position would ever close.")
        return problems


@dataclass
class Trade:
    symbol: str
    side: int                     # +1 long, -1 short
    entry_time: int               # ms, the signal candle's close
    entry_price: float
    qty: float
    take_profit: Optional[float]
    stop_loss: Optional[float]
    entry_fee: float
    exit_time: Optional[int] = None
    exit_price: Optional[float] = None
    exit_reason: str = "open"     # take_profit | stop_loss | trailing_stop | max_hold | drawdown | liquidation | open
    exit_fee: float = 0.0
    funding: float = 0.0
    adverse_pct: float = 0.0      # worst move against the entry while held, % of price (<= 0)
    entry_row: int = 0
    seeded: bool = False          # carried in from live, not opened by the backtest
    leverage: float = 1.0
    confidence: Optional[float] = None
    initial_stop: Optional[float] = None

    @property
    def notional(self) -> float:
        return self.qty * self.entry_price

    @property
    def margin(self) -> float:
        return self.notional / (self.leverage or 1.0)

    def gross(self, price: float) -> float:
        return self.side * self.qty * (price - self.entry_price)

    @property
    def pnl(self) -> float:
        """Net result: realized if closed, marked at exit_price if open
        (no exit fee then, as the scorecard counts open positions)."""
        return self.gross(self.exit_price) - self.entry_fee - self.exit_fee + self.funding


@dataclass
class BacktestResult:
    config: BacktestConfig
    symbols: List[str]
    trades: List[Trade]
    times: np.ndarray             # close time (ms) of each simulated minute
    equity: np.ndarray            # account equity at each minute's close
    open_positions: np.ndarray    # positions open at each minute's close
    exposure: np.ndarray          # total notional at each minute's close
    limit_days: List[int]         # UTC days (ms) drawdown protection triggered
    liquidations: List[int]       # times (ms) the account was liquidated
    events: List[Dict]            # risk events, in order
    initial_equity: float
    status: str = "completed"     # completed | cancelled
    blocked_entries: Dict[str, int] = field(default_factory=dict)   # signals refused, by rule
    limit_orders: Dict[str, int] = field(default_factory=dict)      # limit entries: placed, filled, expired, cancelled


@dataclass
class _PendingEntry:
    """A limit entry resting on the book."""
    side: int
    limit: float
    qty: float
    notional: float
    margin: float
    take_profit: Optional[float]
    stop_loss: Optional[float]
    confidence: float
    expires_row: int


def _ffill(a: np.ndarray) -> np.ndarray:
    return pd.DataFrame(a).ffill().to_numpy()


def _windows_mask(times: np.ndarray, windows: Sequence[Tuple[int, int]]) -> np.ndarray:
    mask = np.zeros(len(times), dtype=bool)
    for start, end in windows:
        mask |= (times >= start) & (times < end)
    return mask


class _PresetSource:
    """Given per-coin Signals (tests, or signals computed elsewhere)."""
    def __init__(self, signals: Dict[str, Signals]):
        self.signals = signals
        self.by_row: Dict[int, List[Candidate]] = {}

    def prepare(self, bars: BarView, symbols: List[str], min_confidence: float, allow_shorts: bool, first_row: int):
        for j, s in enumerate(symbols):
            sig = self.signals[s]
            for b in np.nonzero((sig.side != 0) & (sig.confidence >= min_confidence))[0]:
                side = int(sig.side[b])
                if side < 0 and not allow_shorts or bars.rows[b] < first_row:
                    continue
                price = float(bars.close[b, j])
                sl = sig.stop_loss_pct[b] if sig.stop_loss_pct is not None else float("nan")
                self.by_row.setdefault(int(bars.rows[b]), []).append(Candidate(
                    col=j, side=side, confidence=float(sig.confidence[b]), signal_price=price,
                    take_profit_price=price * (1 + side * sig.take_profit_pct[b] / 100.0),
                    stop_loss_price=None if math.isnan(sl) else price * (1 - side * sl / 100.0),
                    recompute_exits_after_fill=True,
                ))

    def candidates(self, row, bar_index, is_flat):
        return self.by_row.get(row, [])


def simulate(
    grid: MinuteGrid,
    config: BacktestConfig = BacktestConfig(),
    start_ms: Optional[int] = None,
    signals: Optional[Dict[str, Signals]] = None,
    entries_blocked_windows: Sequence[Tuple[int, int]] = (),
    initial_positions: Sequence[Trade] = (),
    progress: Optional[Callable[[int, int, int], None]] = None,
    should_cancel: Optional[Callable[[], bool]] = None,
    on_stage: Optional[Callable[[str, Dict], None]] = None,
) -> BacktestResult:
    """
    Runs the portfolio from `start_ms` (earlier rows only warm up the
    strategy) to the end of the grid. `signals` replaces the strategy with
    given per-coin signals. `initial_positions` are already open at the
    start (live's book in a validation). `progress(done, total, trades)` is
    called every ~1% of the way; when `should_cancel()` turns true the run
    stops there, with status "cancelled" and open positions marked.
    `on_stage(stage, detail)` reports the phases before that: "signals"
    once per coin while a fast-path strategy's signals are computed, then
    "simulating".
    """
    problems = config.validate()
    if problems:
        raise ValueError(" ".join(problems))

    symbols = grid.symbols
    col = {s: j for j, s in enumerate(symbols)}
    close_times = grid.close_times
    first = 0 if start_ms is None else int(np.searchsorted(close_times, start_ms))
    total = len(close_times) - first
    mark = _ffill(grid.close)
    blocked = _windows_mask(close_times, entries_blocked_windows)
    bars = resample(grid, config.timeframe)
    bar_at_row = {int(r): b for b, r in enumerate(bars.rows)}

    bot_config = {"stop_loss_enabled": config.stop_loss_mode != "off", "stop_loss_pct": config.stop_loss_pct,
                  "take_profit_pct": config.take_profit_pct, "leverage": config.leverage,
                  "investment_amount": config.initial_equity}
    if signals is not None:
        source = _PresetSource(signals)
        source.prepare(bars, symbols, config.min_confidence, config.allow_shorts, first)
    else:
        source = make_source(config.strategy_id, config.strategy_params, config.leverage, symbols, bot_config,
                             force_strategy_code=config.use_strategy_code)
        on_coin = (lambda j: on_stage("signals", {"coin": symbols[j], "index": j, "count": len(symbols)})) if on_stage else None
        source.prepare(bars, config.min_confidence, config.allow_shorts, first, on_coin)
    code_driven = signals is None and not hasattr(source, "by_row")

    ref = grid.reference
    if config.needs_btc and ref is None:
        raise ValueError("The correlated-exposure rules need BTC's candles alongside the coins.")
    betas = hour_of_row = btc_close = None
    if config.max_btc_exposure_pct is not None:
        betas = rolling_betas(ref.hourly, ref.hourly_reference, config.beta_lookback_hours)
        # The last hour fully closed by each minute's close: no look-ahead.
        hour_of_row = np.searchsorted(ref.hour_close_times, close_times, side="right") - 1
    if config.btc_drop_pause_pct is not None:
        btc_close = _ffill(ref.close[:, None])[:, 0]
    blocked_entries = {"btc_exposure_cap": 0, "btc_drop_pause": 0}
    btc_paused = False
    maker_fee = config.maker_fee_pct / 100.0
    pending: Dict[int, _PendingEntry] = {}
    limit_orders = {"placed": 0, "filled": 0, "expired": 0, "cancelled": 0}

    funding_at: Dict[int, List[Tuple[int, float]]] = {}
    base = grid.open_times[0] if len(grid.open_times) else 0
    for s, (times, rates) in grid.funding.items():
        if s not in col:
            continue
        idx = (times - base) // MINUTE_MS
        for r, rate in zip(idx, rates):
            if first <= r < len(close_times):
                funding_at.setdefault(int(r), []).append((col[s], float(rate)))

    fee = config.fee_pct / 100.0
    wallet = config.initial_equity
    open_pos: Dict[int, Trade] = {}
    trades: List[Trade] = []
    for t in initial_positions:
        open_pos[col[t.symbol]] = t
        trades.append(t)

    equity_curve = np.empty(total)
    open_curve = np.empty(total, dtype=np.int32)
    exposure_curve = np.empty(total)
    limit_days: List[int] = []
    liquidations: List[int] = []
    events: List[Dict] = []
    current_day, day_start, day_peak = None, config.initial_equity, config.initial_equity
    entries_stopped_today = False
    status = "completed"
    report_every = max(1, total // 100)

    def unrealized(r: int) -> float:
        return sum(p.gross(mark[r, j]) for j, p in open_pos.items() if not math.isnan(mark[r, j]))

    def notional_now(r: int) -> float:
        return sum(p.qty * mark[r, j] for j, p in open_pos.items() if not math.isnan(mark[r, j]))

    def close_position(j: int, r: int, price: float, reason: str, rate: Optional[float] = None) -> None:
        nonlocal wallet
        p = open_pos.pop(j)
        p.exit_time, p.exit_price, p.exit_reason = int(close_times[r]), price, reason
        p.exit_fee = p.qty * price * (fee if rate is None else rate)
        wallet += p.gross(price) - p.exit_fee

    def crossed(side: int, hi: float, lo: float, level: float) -> bool:
        """Whether a limit buying (side +1) or selling (-1) at `level` fills
        in a candle: traded through it, or touched with limit_fill_on_touch."""
        if config.limit_fill_on_touch:
            return lo <= level if side > 0 else hi >= level
        return lo < level if side > 0 else hi > level

    def cancel_pending() -> None:
        limit_orders["cancelled"] += len(pending)
        pending.clear()

    def close_all(r: int, reason: str) -> None:
        slip = config.close_all_slippage_pct / 100.0
        for j in list(open_pos):
            close_position(j, r, mark[r, j] * (1 - open_pos[j].side * slip), reason)

    def flat(j: int) -> bool:
        return j not in open_pos and j not in pending

    def beta(r: int, j: int) -> Optional[float]:
        h = hour_of_row[r]
        return float(betas[h, j]) if h >= 0 else None

    if on_stage is not None:
        on_stage("simulating", {"count": len(symbols)})
    last_row = first - 1
    # Warm-up rows feed a strategy's own code (its candle buffers) without trading.
    if code_driven:
        for r in range(0, first):
            if r in bar_at_row:
                source.candidates(r, bar_at_row[r], flat)

    for k, r in enumerate(range(first, len(close_times))):
        if should_cancel is not None and k % report_every == 0 and should_cancel():
            status = "cancelled"
            break
        if progress is not None and k % report_every == 0:
            progress(k, total, len(trades))
        now = int(close_times[r])
        day = now - now % DAY_MS
        if day != current_day:
            current_day = day
            day_start = day_peak = wallet + unrealized(r - 1 if r > 0 else r)
            entries_stopped_today = False

        # 1. Resting exits.
        exit_slip = config.exit_slippage_pct / 100.0
        for j in list(open_pos):
            p = open_pos[j]
            if p.entry_row >= r and not p.seeded:
                continue
            hi, lo = grid.high[r, j], grid.low[r, j]
            if math.isnan(hi):
                continue
            worst = lo if p.side > 0 else hi
            p.adverse_pct = min(p.adverse_pct, p.side * (worst / p.entry_price - 1) * 100.0)
            if p.stop_loss is not None and (lo <= p.stop_loss if p.side > 0 else hi >= p.stop_loss):
                reason = "trailing_stop" if p.initial_stop is not None and p.stop_loss != p.initial_stop else "stop_loss"
                close_position(j, r, p.stop_loss * (1 - p.side * exit_slip), reason)
            elif p.take_profit is not None and config.take_profit_order == "limit":
                if crossed(-p.side, hi, lo, p.take_profit):
                    close_position(j, r, p.take_profit, "take_profit", rate=maker_fee)
                elif config.max_hold_minutes is not None and (r - p.entry_row) >= config.max_hold_minutes:
                    close_position(j, r, grid.close[r, j] * (1 - p.side * exit_slip), "max_hold")
            elif p.take_profit is not None and (hi >= p.take_profit if p.side > 0 else lo <= p.take_profit):
                close_position(j, r, p.take_profit * (1 - p.side * exit_slip), "take_profit")
            elif config.max_hold_minutes is not None and (r - p.entry_row) >= config.max_hold_minutes:
                close_position(j, r, grid.close[r, j] * (1 - p.side * exit_slip), "max_hold")

        # 1b. Resting limit entries fill, or expire.
        for j in list(pending):
            o = pending[j]
            hi, lo = grid.high[r, j], grid.low[r, j]
            if not math.isnan(lo) and crossed(o.side, hi, lo, o.limit):
                del pending[j]
                trade = Trade(symbol=symbols[j], side=o.side, entry_time=now, entry_price=o.limit, qty=o.qty,
                              take_profit=o.take_profit, stop_loss=o.stop_loss, initial_stop=o.stop_loss,
                              entry_fee=o.qty * o.limit * maker_fee, entry_row=r, leverage=config.leverage,
                              confidence=o.confidence)
                wallet -= trade.entry_fee
                open_pos[j] = trade
                trades.append(trade)
                limit_orders["filled"] += 1
            elif r >= o.expires_row:
                del pending[j]
                limit_orders["expired"] += 1

        # 2. Funding (a long pays a positive rate).
        for j, rate in funding_at.get(r, ()):
            p = open_pos.get(j)
            if p is not None and not math.isnan(mark[r, j]):
                amount = -p.side * p.qty * mark[r, j] * rate
                p.funding += amount
                wallet += amount

        # 3. Drawdown protection, daily loss, liquidation, trailing stops.
        equity = wallet + unrealized(r)
        day_peak = max(day_peak, equity)
        monitor_up = not blocked[r]
        basis = day_start if config.drawdown_basis == "day_start" else day_peak
        drawdown = (basis - equity) / basis if basis > 0 else 0.0
        if config.daily_drawdown_enabled and monitor_up and not entries_stopped_today \
                and drawdown >= config.max_daily_drawdown_pct:
            entries_stopped_today = True
            limit_days.append(day)
            closed = len(open_pos)
            if config.drawdown_policy == "close_all" and open_pos:
                close_all(r, "drawdown")
                equity = wallet
            events.append({"time": now, "kind": "drawdown_limit", "drawdown_pct": drawdown * 100.0,
                           "policy": config.drawdown_policy,
                           "positions_closed": closed if config.drawdown_policy == "close_all" else 0})
        if config.max_daily_loss_usd is not None and monitor_up and not entries_stopped_today \
                and day_start - equity >= config.max_daily_loss_usd:
            entries_stopped_today = True
            events.append({"time": now, "kind": "max_daily_loss", "loss": day_start - equity})
        maintenance = notional_now(r) * config.maintenance_margin_pct / 100.0
        if open_pos and equity <= maintenance:
            closed = len(open_pos)
            close_all(r, "liquidation")
            liquidations.append(now)
            entries_stopped_today = True
            equity = wallet
            events.append({"time": now, "kind": "liquidation", "positions_closed": closed})
        if entries_stopped_today and pending:
            cancel_pending()
        if config.trailing_stop:
            for j, p in open_pos.items():
                price = grid.close[r, j]
                if p.entry_row >= r or math.isnan(price):
                    continue
                new = compute_trailing_stop_update(p.side > 0, p.entry_price, price, p.stop_loss,
                                                   config.trailing_activation_pct, config.trailing_distance_pct)
                if new is not None:
                    p.stop_loss = new

        # BTC's move over the pause window, and the pause starting.
        btc_move = None
        if btc_close is not None and r >= config.btc_drop_window_minutes:
            btc_move = (btc_close[r] / btc_close[r - config.btc_drop_window_minutes] - 1) * 100.0
            paused = btc_move_blocks(1, btc_move, config.btc_drop_pause_pct)
            if paused and not btc_paused:
                events.append({"time": now, "kind": "btc_drop_pause", "btc_move_pct": btc_move,
                               "window_minutes": config.btc_drop_window_minutes})
            btc_paused = paused

        # 4. Entries.
        cands = source.candidates(r, bar_at_row.get(r), flat)
        if cands and monitor_up and not entries_stopped_today:
            capacity = day_start * config.reference_leverage
            per_order_cap = (day_start * min(config.reference_leverage, PER_ORDER_REFERENCE_LEVERAGE)
                             * config.max_notional_per_order_pct)
            # Resting limit entries hold their slot, notional and margin.
            used_margin = sum(p.margin for p in open_pos.values()) + sum(o.margin for o in pending.values())
            pending_notional = sum(o.notional for o in pending.values())
            btc_exposure = None
            if betas is not None:
                btc_exposure = btc_weighted_exposure(
                    [(p.side, p.qty * mark[r, q], beta(r, q)) for q, p in open_pos.items() if not math.isnan(mark[r, q])]
                    + [(o.side, o.notional, beta(r, q)) for q, o in pending.items()])
            for c in cands:
                j = c.col
                price = grid.close[r, j]
                if j in open_pos or j in pending or math.isnan(price) or price <= 0:
                    continue
                if len(open_pos) + len(pending) >= config.max_concurrent_positions:
                    break
                if btc_move_blocks(c.side, btc_move, config.btc_drop_pause_pct):
                    blocked_entries["btc_drop_pause"] += 1
                    continue
                limit = config.entry_order == "limit"
                fill = price * (1 - c.side * config.limit_offset_pct / 100.0) if limit \
                    else price * (1 + c.side * config.entry_slippage_pct / 100.0)
                tp, sl = compute_exit_levels(fill, c.side > 0, bot_config, c.take_profit_price, c.stop_loss_price,
                                             c.signal_price, c.recompute_exits_after_fill)
                if config.take_profit_mode == "fixed":
                    tp = fill * (1 + c.side * config.take_profit_pct / 100.0)
                elif config.take_profit_mode == "off":
                    tp = None
                if config.stop_loss_mode == "fixed":
                    sl = fill * (1 - c.side * config.stop_loss_pct / 100.0)
                notional = _position_notional(config, day_start, equity, used_margin, fill, sl)
                if notional is None or notional <= 0:
                    continue
                if notional > per_order_cap:
                    continue
                if notional_now(r) + pending_notional + notional > capacity * config.max_aggregate_notional_pct:
                    continue
                if btc_exposure is not None and not exposure_cap_allows(
                        btc_exposure, c.side, notional, beta(r, j), day_start, config.max_btc_exposure_pct):
                    blocked_entries["btc_exposure_cap"] += 1
                    continue
                margin = notional / config.leverage
                if used_margin + margin > equity:
                    continue                                   # not enough free margin
                # Live sizes the quantity off the signal candle's close (the
                # strategy's trade_capital / close); slippage then moves the
                # fill, not the quantity.
                qty = notional / price
                if limit:
                    pending[j] = _PendingEntry(side=c.side, limit=fill, qty=qty, notional=notional, margin=margin,
                                               take_profit=tp, stop_loss=sl, confidence=c.confidence,
                                               expires_row=r + config.limit_timeout_minutes)
                    limit_orders["placed"] += 1
                    used_margin += margin
                    pending_notional += notional
                    if btc_exposure is not None:
                        btc_exposure += btc_weighted_exposure([(c.side, notional, beta(r, j))])
                    continue
                trade = Trade(symbol=symbols[j], side=c.side, entry_time=now, entry_price=fill, qty=qty,
                              take_profit=tp, stop_loss=sl, initial_stop=sl, entry_fee=qty * fill * fee,
                              entry_row=r, leverage=config.leverage, confidence=c.confidence)
                wallet -= trade.entry_fee
                used_margin += margin
                if btc_exposure is not None:
                    btc_exposure += btc_weighted_exposure([(c.side, notional, beta(r, j))])
                open_pos[j] = trade
                trades.append(trade)

        equity_curve[k] = wallet + unrealized(r)
        open_curve[k] = len(open_pos)
        exposure_curve[k] = notional_now(r)
        last_row = r

    done = last_row - first + 1
    if last_row >= 0:
        for j, p in open_pos.items():
            p.exit_price = mark[last_row, j]
            p.exit_time = int(close_times[last_row])
    if progress is not None:
        progress(done, total, len(trades))

    return BacktestResult(
        config=config, symbols=symbols, trades=trades,
        times=close_times[first:first + done], equity=equity_curve[:done], open_positions=open_curve[:done],
        exposure=exposure_curve[:done], limit_days=limit_days, liquidations=liquidations, events=events,
        initial_equity=config.initial_equity, status=status,
        blocked_entries={k: v for k, v in blocked_entries.items() if v} if config.needs_btc else {},
        limit_orders={**limit_orders, "open_at_end": len(pending)} if config.entry_order == "limit" else {},
    )


BTC_SYMBOL = "BTCUSDT"


def btc_reference(config: BacktestConfig) -> Dict:
    """grid_from_cache arguments for the correlated-exposure rules -- none when they're off."""
    if not config.needs_btc:
        return {}
    return {"reference_symbol": BTC_SYMBOL, "lookback_hours": config.beta_lookback_hours}


def _position_notional(config: BacktestConfig, day_start: float, equity: float, used_margin: float,
                       fill: float, stop: Optional[float]) -> Optional[float]:
    mode, value = config.sizing_mode, config.sizing_value
    if mode == "live":
        investment = compute_dynamic_investment_amount(config.leverage, config.max_concurrent_positions,
                                                       config.max_aggregate_notional_pct, day_start)
        return investment * STRATEGY_CAPITAL_ENVELOPE_PCT
    if mode == "fixed_notional":
        return value
    if mode == "fixed_margin":
        return value * config.leverage
    if mode == "percent_equity":
        return max(0.0, equity - used_margin) * value / 100.0 * config.leverage
    if mode == "risk_per_trade":
        if stop is None or stop <= 0:
            return None
        distance = abs(fill - stop) / fill
        return equity * value / 100.0 / distance if distance > 0 else None
    raise ValueError(f"Unknown sizing mode {mode!r}")
