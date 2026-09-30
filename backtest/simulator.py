"""
The portfolio, minute by minute: live's entry gates, sizing and exits
replayed over a MinuteGrid.

Each minute, in the order live does it:
  1. Resting exits fill on that minute's range: a take-profit when the
     high reaches it, a stop (if the bot has one) when the low does -- the
     stop first if both are touched, the pessimistic reading of one candle.
     A position past max_hold_minutes (if set) closes at the minute's close.
  2. Funding is paid or received at each coin's funding times.
  3. The account is marked at the close: at or past the daily loss limit
     (from the UTC day's starting equity) every position is closed and new
     entries wait for the next day, as monitor_loop's close-all does; at or
     below maintenance margin Binance liquidates everything.
  4. Signals from candles closing this minute become entries, if the coin
     has no position and they pass live's gates (OrderManager.submit_entry
     and RiskEngine): confidence, shorts, concurrent positions, per-order
     and aggregate notional caps, and the daily loss check.

Fills: an entry fills at the signal candle's close moved against it by
entry_slippage_pct; exits fill at their trigger moved against them by
exit_slippage_pct; close-alls at the close by close_all_slippage_pct.
Defaults are the averages measured from live fills on 30 Sep 2026 (take-
profits on the demo exchange filled 0.14% below their trigger on average).
Fees are 0.04% of notional per side (live's measured rate).

While the engine was down (`entries_blocked_windows`) there are no entries
and no close-all -- but resting take-profits and stops still fill, since
they live on the exchange.
"""
import math
from dataclasses import dataclass, field, replace
from typing import Dict, Iterable, List, Optional, Sequence, Tuple

import numpy as np
import pandas as pd

from backtest.data import MINUTE_MS, MinuteGrid
from backtest.goal_hunter_signals import GoalHunterParams, Signals, compute_signals
from core.config.settings import MAX_LEVERAGE

DAY_MS = 86_400_000

# trading_engine._STRATEGY_CAPITAL_ENVELOPE_PCT: the share of
# investment_amount a strategy sizes one trade with.
_STRATEGY_CAPITAL_ENVELOPE_PCT = 0.20


@dataclass(frozen=True)
class BacktestConfig:
    """Defaults are the live settings on 30 Sep 2026 (system_settings,
    system_flags and bot_configs)."""
    initial_equity: float = 10_000.0
    leverage: float = 20.0
    reference_leverage: float = MAX_LEVERAGE
    max_concurrent_positions: int = 50
    max_aggregate_notional_pct: float = 0.05
    max_notional_per_order_pct: float = 0.05
    max_daily_drawdown_pct: float = 0.10
    dynamic_sizing: bool = True
    investment_amount: float = 2163.0          # used when dynamic sizing is off
    min_confidence: float = 0.80
    allow_shorts: bool = False
    fee_pct: float = 0.04                      # per side, % of notional
    entry_slippage_pct: float = 0.11
    exit_slippage_pct: float = 0.14
    close_all_slippage_pct: float = 0.15
    maintenance_margin_pct: float = 1.0        # % of notional (a conservative flat rate)
    stop_loss_pct: Optional[float] = None      # % of price from entry; None = no stop (live)
    max_hold_minutes: Optional[int] = None     # None = hold until the target (live)
    params: GoalHunterParams = field(default_factory=GoalHunterParams)

    def with_(self, **changes) -> "BacktestConfig":
        return replace(self, **changes)


@dataclass
class Trade:
    symbol: str
    side: int                     # +1 long, -1 short
    entry_time: int               # ms, the signal candle's close
    entry_price: float
    qty: float
    take_profit: float
    stop_loss: Optional[float]
    entry_fee: float
    exit_time: Optional[int] = None
    exit_price: Optional[float] = None
    exit_reason: str = "open"     # take_profit | stop_loss | max_hold | daily_limit | liquidation | open
    exit_fee: float = 0.0
    funding: float = 0.0
    adverse_pct: float = 0.0      # worst move against the entry while held, % of price (<= 0)
    entry_row: int = 0
    seeded: bool = False          # carried in from live, not opened by the backtest

    @property
    def notional(self) -> float:
        return self.qty * self.entry_price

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
    limit_days: List[int]         # UTC days (ms) the daily loss limit closed everything
    liquidations: List[int]       # times (ms) the account was liquidated
    initial_equity: float


def _ffill(a: np.ndarray) -> np.ndarray:
    return pd.DataFrame(a).ffill().to_numpy()


def _windows_mask(times: np.ndarray, windows: Iterable[Tuple[int, int]]) -> np.ndarray:
    mask = np.zeros(len(times), dtype=bool)
    for start, end in windows:
        mask |= (times >= start) & (times < end)
    return mask


def simulate(
    grid: MinuteGrid,
    config: BacktestConfig = BacktestConfig(),
    start_ms: Optional[int] = None,
    signals: Optional[Dict[str, Signals]] = None,
    entries_blocked_windows: Sequence[Tuple[int, int]] = (),
    initial_positions: Sequence[Trade] = (),
) -> BacktestResult:
    """
    Runs the portfolio from `start_ms` (earlier rows only warm up the
    indicators) to the end of the grid. `initial_positions` are positions
    already open at the start (e.g. live's book when a validation window
    opens); their symbol must be in the grid.
    """
    symbols = grid.symbols
    col = {s: j for j, s in enumerate(symbols)}
    if signals is None:
        signals = {
            s: compute_signals(grid.high[:, j], grid.low[:, j], grid.close[:, j], config.params, config.leverage)
            for j, s in enumerate(symbols)
        }

    close_times = grid.close_times
    first = 0 if start_ms is None else int(np.searchsorted(close_times, start_ms))
    rows = range(first, len(close_times))
    mark = _ffill(grid.close)
    blocked = _windows_mask(close_times, entries_blocked_windows)

    # Candidate entries per row: coin columns whose signal passes the
    # strategy-level gates (confidence, shorts).
    side_matrix = np.stack([signals[s].side for s in symbols], axis=1) if symbols else np.zeros((len(close_times), 0))
    conf_matrix = np.stack([signals[s].confidence for s in symbols], axis=1) if symbols else side_matrix
    wanted = (side_matrix != 0) & (conf_matrix >= config.min_confidence)
    if not config.allow_shorts:
        wanted &= side_matrix > 0
    cand_rows, cand_cols = np.nonzero(wanted)
    candidates: Dict[int, List[int]] = {}
    for r, c in zip(cand_rows, cand_cols):
        if r >= first:
            candidates.setdefault(int(r), []).append(int(c))
    take_profit_pct = {s: signals[s].take_profit_pct for s in symbols}

    # Funding events by row.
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

    equity_curve = np.empty(len(rows))
    open_curve = np.empty(len(rows), dtype=np.int32)
    limit_days: List[int] = []
    liquidations: List[int] = []
    current_day, baseline, halted = None, config.initial_equity, False

    def unrealized(r: int) -> float:
        return sum(p.gross(mark[r, j]) for j, p in open_pos.items() if not math.isnan(mark[r, j]))

    def close_position(j: int, r: int, price: float, reason: str) -> None:
        nonlocal wallet
        p = open_pos.pop(j)
        p.exit_time, p.exit_price, p.exit_reason = int(close_times[r]), price, reason
        p.exit_fee = p.qty * price * fee
        wallet += p.gross(price) - p.exit_fee

    def close_all(r: int, reason: str) -> None:
        slip = config.close_all_slippage_pct / 100.0
        for j in list(open_pos):
            p = open_pos[j]
            close_position(j, r, mark[r, j] * (1 - p.side * slip), reason)

    for k, r in enumerate(rows):
        now = int(close_times[r])
        day = now - now % DAY_MS
        if day != current_day:
            current_day = day
            baseline = wallet + unrealized(r - 1 if r > 0 else r)
            halted = False

        # 1. Resting exits.
        for j in list(open_pos):
            p = open_pos[j]
            if p.entry_row >= r and not p.seeded:
                continue
            hi, lo = grid.high[r, j], grid.low[r, j]
            if math.isnan(hi):
                continue
            worst = lo if p.side > 0 else hi
            p.adverse_pct = min(p.adverse_pct, p.side * (worst / p.entry_price - 1) * 100.0)
            exit_slip = config.exit_slippage_pct / 100.0
            if p.stop_loss is not None and (lo <= p.stop_loss if p.side > 0 else hi >= p.stop_loss):
                close_position(j, r, p.stop_loss * (1 - p.side * exit_slip), "stop_loss")
            elif hi >= p.take_profit if p.side > 0 else lo <= p.take_profit:
                close_position(j, r, p.take_profit * (1 - p.side * exit_slip), "take_profit")
            elif config.max_hold_minutes is not None and (r - p.entry_row) >= config.max_hold_minutes:
                close_position(j, r, grid.close[r, j] * (1 - p.side * exit_slip), "max_hold")

        # 2. Funding (a long pays a positive rate).
        for j, rate in funding_at.get(r, ()):
            p = open_pos.get(j)
            if p is not None and not math.isnan(mark[r, j]):
                amount = -p.side * p.qty * mark[r, j] * rate
                p.funding += amount
                wallet += amount

        # 3. Daily loss limit and liquidation.
        equity = wallet + unrealized(r)
        monitor_up = not blocked[r]
        if monitor_up and open_pos and baseline > 0 and not halted \
                and (baseline - equity) / baseline >= config.max_daily_drawdown_pct:
            close_all(r, "daily_limit")
            limit_days.append(day)
            halted = True
            equity = wallet
        maintenance = sum(p.qty * mark[r, j] for j, p in open_pos.items()) * config.maintenance_margin_pct / 100.0
        if open_pos and equity <= maintenance:
            close_all(r, "liquidation")
            liquidations.append(now)
            halted = True
            equity = wallet

        # 4. Entries.
        if monitor_up and not halted and r in candidates:
            if baseline > 0 and (baseline - equity) / baseline >= config.max_daily_drawdown_pct:
                pass                                   # validate_account_drawdown refuses every entry
            else:
                capacity = baseline * config.reference_leverage
                if config.dynamic_sizing:
                    target_notional = config.max_aggregate_notional_pct * baseline / max(1, config.max_concurrent_positions) * config.leverage
                else:
                    target_notional = config.investment_amount * _STRATEGY_CAPITAL_ENVELOPE_PCT
                for j in candidates[r]:
                    price = grid.close[r, j]
                    if j in open_pos or math.isnan(price) or price <= 0:
                        continue
                    if len(open_pos) >= config.max_concurrent_positions:
                        break
                    qty = target_notional / price
                    notional = qty * price
                    if notional > capacity * config.max_notional_per_order_pct:
                        continue
                    committed = sum(p.qty * mark[r, jj] for jj, p in open_pos.items() if not math.isnan(mark[r, jj]))
                    if committed + notional > capacity * config.max_aggregate_notional_pct:
                        continue
                    side = int(side_matrix[r, j])
                    fill = price * (1 + side * config.entry_slippage_pct / 100.0)
                    tp = fill * (1 + side * take_profit_pct[symbols[j]][r] / 100.0)
                    sl = fill * (1 - side * config.stop_loss_pct / 100.0) if config.stop_loss_pct else None
                    trade = Trade(symbol=symbols[j], side=side, entry_time=now, entry_price=fill, qty=qty,
                                  take_profit=tp, stop_loss=sl, entry_fee=qty * fill * fee, entry_row=r)
                    wallet -= trade.entry_fee
                    open_pos[j] = trade
                    trades.append(trade)

        equity_curve[k] = wallet + unrealized(r)
        open_curve[k] = len(open_pos)

    last = len(close_times) - 1
    for j, p in open_pos.items():
        p.exit_price = mark[last, j]
        p.exit_time = int(close_times[last])

    return BacktestResult(
        config=config, symbols=symbols, trades=trades,
        times=close_times[first:], equity=equity_curve, open_positions=open_curve,
        limit_days=limit_days, liquidations=liquidations, initial_equity=config.initial_equity,
    )
