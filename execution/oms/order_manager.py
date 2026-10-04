import asyncio
import json
import re
from dataclasses import dataclass
from datetime import date, timedelta
from typing import Dict, List, Optional, Tuple

from sqlalchemy import text

from core.config.settings import settings
from core.exceptions import (
    RiskViolationError, ExecutionError, OrderNotFoundError, OrderRejectedError, OrderWouldTriggerImmediatelyError,
    ReduceOnlyRejectedError,
)
from core.logging import setup_logger, notify
from core.alerting import send_alert
from risk.position_rules import compute_exit_levels, exit_price_problem, max_quantity_for_risk
from risk.exposure_rules import beta_weight, btc_weighted_exposure, exposure_cap_allows
from risk.peak_drawdown import BREACHED_FLAG as PEAK_DRAWDOWN_FLAG, breaches as peak_breaches, drawdown_from_peak
from core.time_utils import trading_day, utcnow, utcfromtimestamp, to_epoch_ms
from core.models.enums import OrderSide, OrderType, OrderStatus, PositionSide, PositionStatus, ExitReason
from core.models.events import SignalEvent, ExecutionReportEvent

from database.connection import AsyncSessionLocal
from database.repository import TradingRepository
from database.models.position import Position

from execution.brokers.base import BrokerClient
from execution.oms.idempotency import IdempotencyKeyGenerator
from execution.oms.state_machine import OrderStateMachine
from execution.oms.position_store import PositionStore, PositionSnapshot, _PENDING_ENTRY_MAX_AGE_SECONDS
from execution.oms.locks import PerKeyLock
from execution.oms.recovery import match_closing_fills
from risk.risk_manager import RiskManager

logger = setup_logger("OrderManager")

# review_reason written on a limit entry the timeout sweep cancels -- marks a
# partial fill that then got cancelled as expected, not an incident.
LIMIT_ENTRY_TIMEOUT_REASON = "limit entry not filled in time"
# review_reason on limit entries from before 4 Oct 2026, whose unfilled rest
# was cancelled as soon as part filled -- also expected. (Entries now keep
# filling into their position: _grow_entry_position.)
PARTIAL_LIMIT_ENTRY_REASON = "rest of a partly filled limit entry cancelled"
# review_reason on a resting limit entry the sweep cancels because the
# emergency stop is on (cancel_expired_limit_entries).
EMERGENCY_STOP_ENTRY_REASON = "cancelled: emergency stop active"

def _order_side_sign(order) -> int:
    side = order.side.value if hasattr(order.side, "value") else str(order.side)
    return 1 if side == "BUY" else -1


_ACK_STATUS_MAP = {
    "NEW": OrderStatus.NEW,
    "PARTIALLY_FILLED": OrderStatus.PARTIALLY_FILLED,
    "FILLED": OrderStatus.FILLED,
    "CANCELED": OrderStatus.CANCELED,
    "EXPIRED": OrderStatus.EXPIRED,
    "REJECTED": OrderStatus.REJECTED,
}


def _map_status(raw: Optional[str]) -> Optional[OrderStatus]:
    if raw is None:
        return None
    return _ACK_STATUS_MAP.get(raw.upper())



class _BracketClosedAtMarket(Exception):
    """Raised by _place_bracket_leg_with_retry when price had already passed
    the leg's trigger and the position was closed at market instead -- callers
    stop arming the position's other legs."""


# Binance's own client ids for the orders it places to close positions:
# liquidation ("autoclose-..."), auto-deleverage ("adl_autoclose...") and
# delivery settlement ("settlement_autoclose-...").
_FORCED_CLOSE_ID = re.compile(r"^(autoclose-|adl_autoclose|settlement_autoclose-)")


@dataclass
class EntryOutcome:
    """
    What submit_entry did with a signal: an order was created
    (client_order_id -- whatever happens to it next is tracked on that
    order), or it was refused before any order existed (blocked_reason).
    Recorded for Signal Analytics; trading never branches on it.
    """
    client_order_id: Optional[str] = None
    blocked_reason: Optional[str] = None

class OrderManager:
    """
    The single place order and position state are ever mutated.

    Two entry points cover every way state can change:
      - submit_entry(signal): the ONLY path that opens a new position.
        Writes the order intent to the DB (status=PENDING_NEW) *before*
        calling the broker, so a crash mid-call leaves a recoverable
        trail instead of a silently dropped signal.
      - on_execution_report(event): the ONLY path that marks a position
        open/closed. Registered as the broker's fill callback — paper and
        live brokers both funnel every fill through this one method,
        which is what keeps strategies from ever needing to guess at
        their own position state.

    The emergency stop (risk/kill_switch.py) closes positions through
    _flatten_position, independent of the strategies that opened them.

    Concurrency: every method that mutates order/position state for a
    given (bot_id, symbol) acquires that key's lock from self._locks
    (execution/oms/locks.py) before touching the DB, the broker, or
    PositionStore -- this is what actually prevents a strategy's entry, a
    dashboard modify/close request, a live fill callback, and
    reconciliation from interleaving on the same position (see
    ORDER_LIFECYCLE_AUDIT.md's R1-R5). asyncio.Lock is not reentrant, so
    on_execution_report (the public, lock-acquiring entry point registered
    as the broker's callback) delegates to _apply_execution_report (no
    locking of its own) for the actual work -- every OTHER caller that
    needs to apply an execution report (_place_and_track's synchronous-ack
    path, _reconcile_one_order's status-mismatch path) is already running
    inside the relevant lock by the time it does so, and calls
    _apply_execution_report directly to avoid deadlocking on itself.
    """

    def __init__(
        self,
        broker: BrokerClient,
        risk_manager: RiskManager,
        position_store: PositionStore,
        mark_prices: Dict[str, float],
    ):
        self.broker = broker
        self.risk_manager = risk_manager
        self.position_store = position_store
        self.mark_prices = mark_prices
        self.broker.set_execution_report_handler(self.on_execution_report)
        self._daily_baseline_cache: Optional[Tuple[date, float]] = None
        self._bot_leverage_cache: Dict[int, Tuple[date, float]] = {}
        self._locks = PerKeyLock()
        # Serializes the portfolio-limit check with its reservation across
        # every bot -- see submit_entry.
        self._portfolio_lock = asyncio.Lock()
        # Set by each successful reconcile_broker_state (see engine_health).
        self.last_broker_reconcile_at = None
        # Set by the engine while it may not be the only instance (its lock
        # lease lapsed, or another instance took it) -- entries are refused.
        self.entries_paused_reason: Optional[str] = None
        # Set by TradingEngine._check_account_modes: a Binance account setting
        # that makes every entry unsafe (hedge mode), and per-coin ones
        # (isolated margin) -- see _entry_block_reason and submit_entry.
        self.account_block_reason: Optional[str] = None
        self.blocked_symbols: Dict[str, str] = {}
        # Set by TradingEngine while the Risk tab's limits haven't been read,
        # or one is missing or out of range: entries are refused rather than
        # checked against defaults (risk/limits.py risk_settings_problem).
        self.risk_settings_block_reason: Optional[str] = None
        # The drawdown-from-peak limit's state (risk/peak_drawdown.py), read by
        # TradingEngine with the risk settings: entries are refused while the
        # monitor has flagged a breach, or when current equity is past it.
        self.equity_peak: Optional[float] = None
        self.peak_drawdown_breached = False
        # The limit in force (risk/peak_drawdown.effective_limit), kept current
        # by TradingEngine._load_risk_limits with the peak itself.
        self.peak_drawdown_limit = settings.MAX_DRAWDOWN_FROM_PEAK_PCT
        # Order types and the correlated-exposure cap, set live from the Risk
        # tab (TradingEngine._poll_order_execution). All off = market orders
        # and no cap, the original behaviour.
        #   limit entries: a GTC LIMIT at the signal price -- fills at that
        #   price or better (never above it for a buy), resting as a maker
        #   order when it doesn't fill at once; cancelled after the timeout
        #   (cancel_expired_limit_entries).
        #   limit take-profits: a reduce-only LIMIT at the take-profit price
        #   instead of a TAKE_PROFIT_MARKET algo order.
        #   btc_exposure_cap_pct: refuse an entry that would take the
        #   BTC-weighted exposure (risk/exposure_rules.py) past this % of the
        #   day's starting equity; betas from self.beta_tracker.
        self.limit_entries_enabled = False
        self.limit_entry_timeout_minutes = 5.0
        self.limit_take_profit_enabled = False
        self.btc_exposure_cap_pct: Optional[float] = None
        self.beta_tracker = None
        # position id -> the pending _resize_brackets_soon task.
        self._bracket_resize_tasks: Dict[int, asyncio.Task] = {}

    async def _get_daily_equity_baseline(self) -> float:
        """
        Today's frozen starting equity -- the reference point RiskEngine's
        percentage-based notional limits are computed against. Using a
        value fixed for the day (not continuously-fluctuating live equity)
        avoids a pro-cyclical feedback loop where a losing day shrinks the
        limit right when positions are already open against the old,
        larger one. Shared with monitor_loop.py's drawdown baseline (same
        daily_equity_snapshots row via get_or_create_daily_baseline) --
        whichever process checks first each day creates it. Cached
        in-memory and only refreshed once per calendar day, so this
        doesn't cost a DB round-trip on every single signal.
        """
        today = trading_day()
        if self._daily_baseline_cache is not None and self._daily_baseline_cache[0] == today:
            return self._daily_baseline_cache[1]

        async with AsyncSessionLocal() as session:
            repo = TradingRepository(session)
            current_equity = await repo.get_risk_equity(self.broker, settings.INITIAL_PAPER_BALANCE, use_live_prices=True)
            baseline = await repo.get_or_create_daily_baseline(current_equity)

        self._daily_baseline_cache = (today, baseline)
        return baseline

    async def _get_current_equity(self) -> float:
        """The account's equity right now, for the daily loss check. Live: the
        broker's real balance (cached ~10 s by the REST client); raises
        EquityUnavailableError if it can't be read, which blocks the entry."""
        async with AsyncSessionLocal() as session:
            return await TradingRepository(session).get_risk_equity(
                self.broker, settings.INITIAL_PAPER_BALANCE, use_live_prices=True,
            )

    async def _get_bot_leverage(self, bot_id: int, symbol: str) -> float:
        """
        This bot's configured leverage (bot_configs.leverage, default 5x)
        -- used to scale RiskEngine's percentage-based notional caps by
        the account's actual tradeable capacity (equity * leverage), not
        just raw equity, which is what makes a small leveraged account
        tradeable at all (see RiskEngine's docstring). Cached per bot_id,
        refreshed once per calendar day (same cadence as the equity
        baseline) so a settings change takes effect within a day without
        a DB query on every signal.

        On a cache miss, also PUSHES this leverage to the broker
        (set_leverage) before returning -- Binance never reports a
        symbol's real leverage via positionRisk/account until set_leverage
        has been called for it at least once, and previously the only
        thing that ever called it was the dashboard's Bot Settings save.
        Any bot that opened its first position before someone happened to
        open and save its settings screen traded at whatever leverage
        Binance defaulted to, silently mismatched from bot_configs.
        Confirmed live: two bots (DOGEUSDC, HYPEUSDT) traded for hours at
        Binance's fallback leverage while the DB said 20x. Calling this
        once per bot per day (matching the cache cadence, not every
        signal) closes that gap for every bot automatically instead of
        needing a one-off fix each time a new one hits it.
        """
        today = trading_day()
        cached = self._bot_leverage_cache.get(bot_id)
        if cached is not None and cached[0] == today:
            return cached[1]

        async with AsyncSessionLocal() as session:
            repo = TradingRepository(session)
            config = await repo.get_bot_config(bot_id)
        leverage = float(config.get("leverage") or 5.0)

        try:
            await self.broker.set_leverage(symbol, int(leverage))
        except Exception as e:
            logger.warning(f"Failed to sync leverage for bot {bot_id} ({symbol}) to {leverage}x: {e}")

        self._bot_leverage_cache[bot_id] = (today, leverage)
        return leverage

    # ------------------------------------------------------------------
    # Entry
    # ------------------------------------------------------------------
    async def submit_entry(self, signal: SignalEvent) -> "EntryOutcome":
        symbol, bot_id = signal.symbol, signal.bot_id
        price, qty = signal.suggested_price, signal.suggested_quantity

        if not price or price <= 0:
            logger.error(
                f"[{signal.strategy_id}] {symbol}: signal has no valid suggested_price "
                f"({price!r}) — refusing to fabricate one. Signal dropped."
            )
            return EntryOutcome(blocked_reason="invalid signal: no price")
        if not qty or qty <= 0:
            logger.error(f"[{signal.strategy_id}] {symbol}: signal has no valid suggested_quantity. Signal dropped.")
            return EntryOutcome(blocked_reason="invalid signal: no quantity")
        if self.risk_settings_block_reason:
            logger.warning(f"[EXECUTION BLOCKED] {symbol} ({signal.strategy_id}): {self.risk_settings_block_reason}")
            return EntryOutcome(blocked_reason=self.risk_settings_block_reason)

        # Everything from here on mutates order/position state for this
        # (bot_id, symbol) -- held for the whole method (through placing
        # the order) so a second, concurrent submit_entry for the same key
        # can't observe is_flat()==True in the gap between this check and
        # this attempt's PENDING_NEW/mark_pending write. See D8/R2 in
        # ORDER_LIFECYCLE_AUDIT.md and PositionStore.mark_pending's docstring.
        async with self._locks.get(bot_id, symbol):
            if not self.position_store.is_flat(bot_id, symbol):
                logger.debug(f"[{signal.strategy_id}] {symbol}: bot {bot_id} already holds a position; entry ignored.")
                return EntryOutcome(blocked_reason="bot already has a position or pending entry")
            if symbol in self.blocked_symbols:
                logger.warning(f"[EXECUTION BLOCKED] {symbol} ({signal.strategy_id}): {self.blocked_symbols[symbol]}.")
                return EntryOutcome(blocked_reason=self.blocked_symbols[symbol])
            if symbol in self.position_store.external_positions:
                # Binance nets everything on a coin into one position (one-way
                # mode): an entry here would merge into a position the bot
                # doesn't track.
                logger.warning(f"[EXECUTION BLOCKED] {symbol} ({signal.strategy_id}): Binance holds an untracked position on this coin.")
                return EntryOutcome(blocked_reason="untracked Binance position on this coin")

            limit_entry = self.limit_entries_enabled
            order_type = OrderType.LIMIT if limit_entry else signal.order_type
            side_sign = 1 if signal.side == OrderSide.BUY else -1
            qty = await self._cap_to_max_quantity(symbol, order_type.value, qty, signal.strategy_id)

            try:
                equity_baseline = await self._get_daily_equity_baseline()
                current_equity = await self._get_current_equity()
                # Not used by the caps (they use a fixed reference leverage);
                # called for its once-a-day push of the bot's leverage to Binance.
                await self._get_bot_leverage(bot_id, symbol)
                min_notional = await self.broker.get_min_notional(symbol)
                self._check_peak_drawdown(current_equity)
                qty = await self._cap_to_max_risk(signal, qty, min(equity_baseline, current_equity), min_notional)

                # Check-and-reserve is one step across ALL bots. The lock
                # above is per (bot, symbol), so without this two bots could
                # both pass the portfolio limits against the same snapshot;
                # and the limits count pending entries (committed_*), since
                # a MARKET entry only becomes an open position once its fill
                # arrives -- live, entries sent seconds apart each saw the
                # same open count and took the book to 51/50. The broker call
                # itself stays outside this lock: the reservation already
                # holds the slot.
                async with self._portfolio_lock:
                    self.risk_manager.validate_signal(
                        symbol, price, qty, equity_baseline, min_notional,
                        open_position_count=self.position_store.committed_count(),
                        current_aggregate_notional=self.position_store.committed_notional(self.mark_prices),
                        current_equity=current_equity,
                    )
                    self._check_btc_exposure(symbol, side_sign, price * qty, equity_baseline)

                    client_order_id = IdempotencyKeyGenerator.generate_client_order_id(
                        strategy_id=signal.strategy_id, symbol=symbol, side=signal.side,
                    )

                    async with AsyncSessionLocal() as session:
                        repo = TradingRepository(session)
                        if await repo.get_order_by_client_id(client_order_id) is not None:
                            logger.info(f"Duplicate signal suppressed (idempotency key {client_order_id} already exists).")
                            return EntryOutcome(blocked_reason="duplicate signal")

                        await repo.create_pending_order({
                            "client_order_id": client_order_id,
                            "bot_id": bot_id,
                            "strategy_id": signal.strategy_id,
                            "symbol": symbol,
                            "side": signal.side,
                            "order_type": order_type,
                            "status": OrderStatus.PENDING_NEW,
                            "price": price,
                            "quantity": qty,
                            "override_take_profit_price": signal.take_profit_price,
                            "override_stop_loss_price": signal.stop_loss_price,
                            "recompute_exits_after_fill": signal.recompute_exits_after_fill,
                            "leg": "ENTRY",
                        })

                    # Marked only now that the intent is durably written -- if
                    # the DB write above had thrown, we'd never reach here and
                    # is_flat() would correctly stay accurate. This is also the
                    # exposure reservation. Cleared by _apply_execution_report
                    # (fill, reject, or expire) or by _reconcile_one_order's
                    # direct EXPIRE path for an entry order that never made it
                    # to the broker at all; see PositionStore.is_flat's
                    # safety-valve fallback if neither ever fires.
                    self.position_store.mark_pending(bot_id, symbol, client_order_id, notional=price * qty, side=side_sign)
            except RiskViolationError as e:
                logger.warning(f"[EXECUTION BLOCKED] {symbol} ({signal.strategy_id}): {e}")
                return EntryOutcome(blocked_reason=f"risk: {e}")

            # Last check before anything reaches the exchange. The emergency
            # stop commits its flag to the database the moment it's pressed,
            # so this also catches an entry that passed validation just before
            # the engine itself heard about the stop.
            block_reason = await self._entry_block_reason()
            if block_reason:
                logger.warning(f"[EXECUTION BLOCKED] {symbol} ({signal.strategy_id}): {block_reason}.")
                await self.mark_cancelled(client_order_id, f"not sent: {block_reason}")
                return EntryOutcome(blocked_reason=block_reason)

            logger.info(
                f"[SIGNAL] {symbol} {signal.side.value} qty={qty} strategy={signal.strategy_id} client_order_id={client_order_id}"
                + (f" LIMIT @ {price}" if limit_entry else "")
            )
            placed = await self._place_and_track(client_order_id, symbol, signal.side.value, order_type.value, qty,
                                                 price=price if limit_entry else None)
            if placed and limit_entry:
                # The emergency stop may have been pressed while this was on
                # its way. A halt sweeps the order book once, so an entry that
                # reached the book just after that rested on, and could fill,
                # under a banner saying entries were stopped (#12 in
                # SAFETY_AUDIT_2026-10-02_REVISED.md). Checked again now it's
                # acknowledged: anything unfilled is cancelled at once; a part
                # already filled becomes a protected position (a halt doesn't
                # close positions).
                late_block = await self._entry_block_reason()
                if late_block:
                    logger.warning(f"[EXECUTION BLOCKED] {symbol} ({signal.strategy_id}): {late_block} -- "
                                   f"cancelling the entry just sent.")
                    await self._cancel_and_mark(symbol, client_order_id, f"entry sent as entries were blocked ({late_block})")
            return EntryOutcome(client_order_id=client_order_id)

    def _beta(self, symbol: str) -> Optional[float]:
        return self.beta_tracker.beta(symbol) if self.beta_tracker is not None else None

    def btc_exposure(self) -> float:
        """BTC-weighted exposure of everything committed (open, pending,
        untracked), in $ -- longs add, shorts subtract."""
        return btc_weighted_exposure(
            (side, notional, self._beta(symbol))
            for symbol, side, notional in self.position_store.committed_exposures(self.mark_prices)
        )

    def _check_btc_exposure(self, symbol: str, side: int, notional: float, equity_baseline: float) -> None:
        """Raises RiskViolationError when this entry would take the BTC-weighted
        exposure past the cap. Called inside the portfolio lock, with the
        other portfolio limits."""
        cap = self.btc_exposure_cap_pct
        if cap is None or equity_baseline <= 0:
            return
        current = self.btc_exposure()
        beta = self._beta(symbol)
        if not exposure_cap_allows(current, side, notional, beta, equity_baseline, cap):
            # Says where THIS entry would take it: "24.2% is at the 25% cap"
            # didn't say the entry itself was what wouldn't fit.
            after = current + side * notional * beta_weight(beta)
            raise RiskViolationError(
                f"BTC-weighted exposure would go from {current / equity_baseline * 100:.1f}% to "
                f"{abs(after) / equity_baseline * 100:.1f}% of equity with this ${notional:,.0f} entry, "
                f"over the {cap:g}% cap"
            )

    def _take_profit_order_type(self) -> OrderType:
        return OrderType.LIMIT if self.limit_take_profit_enabled else OrderType.TAKE_PROFIT_MARKET

    async def cancel_expired_limit_entries(self) -> None:
        """
        Cancels limit entries still unfilled after limit_entry_timeout_minutes
        (also ones placed before a restart, or before the setting was turned
        off) -- or every one, at once, while the emergency stop is on. The order's real final state is then read back from Binance and
        applied, so a partial fill becomes a position for the filled quantity
        (with its take-profit) instead of being lost.
        """
        # While the emergency stop is on, every resting limit entry goes now,
        # not at its timeout -- a backstop for one acknowledged too late for
        # the halt's own sweep and for submit_entry's re-check.
        stopped = self.risk_manager.kill_switch.is_active
        reason = EMERGENCY_STOP_ENTRY_REASON if stopped else LIMIT_ENTRY_TIMEOUT_REASON
        cutoff = utcnow() - (timedelta(0) if stopped else timedelta(minutes=self.limit_entry_timeout_minutes))
        async with AsyncSessionLocal() as session:
            rows = (await session.execute(text("""
                SELECT client_order_id, bot_id, symbol FROM order_executions
                WHERE leg = 'ENTRY' AND CAST(order_type AS TEXT) = 'LIMIT'
                  AND CAST(status AS TEXT) IN ('NEW', 'PARTIALLY_FILLED') AND created_at < :cutoff
            """), {"cutoff": cutoff})).fetchall()
        for client_order_id, bot_id, symbol in rows:
            async with self._locks.get(bot_id, symbol):
                async with AsyncSessionLocal() as session:
                    repo = TradingRepository(session)
                    order = await repo.get_order_by_client_id(client_order_id)
                    if order is None or OrderStateMachine.is_terminal(order.status):
                        continue
                    await repo.update_order(client_order_id, review_reason=reason)
                try:
                    await self.broker.cancel_order(symbol, client_order_id)
                except OrderNotFoundError:
                    pass                    # filled or gone meanwhile -- the read-back below settles it
                except Exception as e:
                    logger.warning(f"Couldn't cancel expired limit entry {client_order_id} ({symbol}): {e}")
                    continue
                logger.info(f"[LIMIT ENTRY EXPIRED] {client_order_id} {symbol}: " + (
                    "emergency stop active" if stopped else f"not filled within {self.limit_entry_timeout_minutes:g} min"
                ) + " -- cancelled.")
                async with AsyncSessionLocal() as session:
                    order = await TradingRepository(session).get_order_by_client_id(client_order_id)
                await self._reconcile_one_order_locked(order)

    async def _entry_block_reason(self) -> Optional[str]:
        """Why an entry must not be sent now, or None. Checks the engine's own
        emergency flag, then the database flags (emergency stop, drawdown-from-
        peak limit) in case the engine hasn't caught up yet; an unreadable flag
        blocks the entry (fail closed)."""
        if self.entries_paused_reason:
            return self.entries_paused_reason
        if self.account_block_reason:
            return self.account_block_reason
        if self.risk_settings_block_reason:
            return self.risk_settings_block_reason
        if self.risk_manager.kill_switch.is_active:
            return "emergency stop active"
        try:
            async with AsyncSessionLocal() as session:
                flags = dict((await session.execute(text(
                    "SELECT key, value FROM system_flags WHERE key IN ('kill_switch_active', :peak)"
                ), {"peak": PEAK_DRAWDOWN_FLAG})).fetchall())
        except Exception as e:
            logger.error(f"Couldn't read the emergency-stop flag, blocking this entry: {e}")
            return "couldn't read the emergency-stop flag"
        if flags.get("kill_switch_active"):
            return "emergency stop active"
        if flags.get(PEAK_DRAWDOWN_FLAG):
            return "drawdown-from-peak limit hit"
        return None

    async def mark_cancelled(self, client_order_id: str, reason: str) -> None:
        """
        Records that an order is gone (cancelled, or never sent) when that was
        done outside _cancel_and_mark -- the emergency stop cancels through
        the broker directly. An unfilled entry's exposure reservation is
        released too. No-op for unknown or already-terminal orders.
        """
        async with AsyncSessionLocal() as session:
            repo = TradingRepository(session)
            order = await repo.get_order_by_client_id(client_order_id)
            if order is None or OrderStateMachine.is_terminal(order.status):
                return
            if self._is_entry_order(order) and order.order_type == OrderType.LIMIT and order.exchange_order_id:
                # A resting limit entry can have partly filled before the
                # cancel: read its real final state back from Binance instead
                # of assuming nothing filled.
                await repo.update_order(client_order_id, review_reason=reason[:255])
                order = await repo.get_order_by_client_id(client_order_id)
                read_back = True
            else:
                await repo.update_order(client_order_id, status=OrderStatus.CANCELED, review_reason=reason[:255])
                read_back = False
        if read_back:
            await self._reconcile_one_order(order)
        elif order.position_id is None:
            self.position_store.clear_pending(order.bot_id, order.symbol, client_order_id)

    def _check_peak_drawdown(self, current_equity: float) -> None:
        """Raises RiskViolationError while the drawdown-from-peak limit is hit:
        flagged by the monitor (it stays until reset from the Risk tab), or
        current equity already past it -- so the limit holds with the monitor
        down too."""
        limit = self.peak_drawdown_limit
        if self.peak_drawdown_breached:
            raise RiskViolationError(
                f"equity hit the {limit * 100:g}% drawdown-from-peak limit; new entries are blocked until "
                f"it's reset on the Risk tab"
            )
        if peak_breaches(self.equity_peak, current_equity, limit):
            raise RiskViolationError(
                f"equity is {drawdown_from_peak(self.equity_peak, current_equity) * 100:.1f}% below its peak of "
                f"${self.equity_peak:,.2f}, past the {limit * 100:g}% drawdown limit"
            )

    async def _cap_to_max_risk(self, signal: SignalEvent, qty: float, equity: float, min_notional: float) -> float:
        """
        Shrinks an entry whose loss at its stop-loss would exceed
        settings.MAX_RISK_PER_TRADE_PCT of `equity` (N3 in
        SAFETY_AUDIT_2026-10-02_REVISED.md): sizes are a fixed amount per bot,
        so how much a stopped trade lost depended only on the coin's
        volatility. The stop measured is the one _place_exit_brackets will
        place (compute_exit_levels, at the signal price). Never enlarges a
        trade; a bot without a stop-loss is left to the notional caps.
        Raises RiskViolationError when even the exchange's minimum order
        would risk too much.
        """
        price = signal.suggested_price
        async with AsyncSessionLocal() as session:
            config = await TradingRepository(session).get_bot_config(signal.bot_id)
        _, stop_price = compute_exit_levels(
            price, signal.side == OrderSide.BUY, config, signal.take_profit_price, signal.stop_loss_price,
            price, signal.recompute_exits_after_fill,
        )
        max_risk_pct = settings.MAX_RISK_PER_TRADE_PCT
        max_qty = max_quantity_for_risk(price, stop_price, equity, max_risk_pct)
        if max_qty is None or qty <= max_qty:
            return qty
        if max_qty * price < min_notional:
            raise RiskViolationError(
                f"even {signal.symbol}'s exchange minimum (${min_notional:g}) would lose more than "
                f"{max_risk_pct * 100:g}% of ${equity:,.0f} equity at its stop-loss ({stop_price:g})"
            )
        logger.warning(
            f"[RISK CAP] {signal.symbol} ({signal.strategy_id}): {qty:g} would lose more than "
            f"{max_risk_pct * 100:g}% of ${equity:,.0f} equity at its stop-loss ({stop_price:g}) -- sending {max_qty:g}."
        )
        return max_qty

    async def _cap_to_max_quantity(self, symbol: str, order_type: str, qty: float, strategy_id: str) -> float:
        """
        Trims an entry to the exchange's per-order maximum (Binance's
        MARKET_LOT_SIZE for market orders) instead of sending a quantity
        it is certain to reject with -4005. Best-effort: if the limit can't
        be read, the order goes out unchanged.
        """
        try:
            max_qty = await self.broker.get_max_quantity(symbol, order_type)
        except Exception as e:
            logger.warning(f"Couldn't read the max order quantity for {symbol}: {e}")
            return qty
        if max_qty and qty > max_qty:
            logger.warning(
                f"[QTY CAPPED] {symbol} ({strategy_id}): {qty} exceeds the exchange's max {order_type} "
                f"quantity {max_qty} -- sending {max_qty}."
            )
            return max_qty
        return qty

    # ------------------------------------------------------------------
    # Broker call + ack handling
    # ------------------------------------------------------------------
    async def _place_and_track(
        self,
        client_order_id: str,
        symbol: str,
        side: str,
        order_type: str,
        qty: float,
        price: Optional[float] = None,
        stop_price: Optional[float] = None,
        reduce_only: bool = False,
        oco_group: Optional[str] = None,
        raise_if_would_trigger: bool = False,
    ) -> bool:
        """
        raise_if_would_trigger=True (bracket legs) re-raises
        OrderWouldTriggerImmediatelyError after recording the rejection, so
        the caller can close the position instead of retrying the leg.

        Places one order and durably records the outcome. Returns True
        only if the broker actually accepted the order (still resting, or
        already filled) -- False for a broker-call failure, a reduce-only
        rejection, or an ack that itself reports a terminal
        REJECTED/EXPIRED/CANCELED outcome. Callers that need to know
        whether an order genuinely made it onto the exchange before doing
        anything else (bracket-leg retry in _place_exit_brackets, the
        place-then-cancel replace in _update_exit_bracket/_flatten_position)
        rely on this return value rather than assuming success.

        Every caller of this method already holds self._locks.get(bot_id,
        symbol) for the position this order belongs to -- so the
        synchronous-ack dispatch below calls _apply_execution_report
        directly rather than the public, lock-acquiring on_execution_report,
        which would deadlock re-entering a lock this same call stack
        already holds (asyncio.Lock is not reentrant).
        """
        if order_type == OrderType.LIMIT.value and price is None and stop_price is not None:
            # A limit exit leg (limit take-profit) rests at its trigger price.
            price, stop_price = stop_price, None
        try:
            extra = {"oco_group": oco_group} if oco_group else {}
            ack = await self.broker.place_order(
                symbol=symbol, side=side, order_type=order_type, quantity=qty,
                client_order_id=client_order_id, price=price, stop_price=stop_price,
                reduce_only=reduce_only, **extra,
            )
        except ReduceOnlyRejectedError as e:
            # Binance has positively confirmed there is nothing of the
            # expected side/size to reduce -- for an exit order sized to
            # exactly match what we believe is open (every reduce-only
            # order this OMS places is), that is strong evidence our local
            # position record is stale, not a transient failure worth
            # blindly retrying. See _reconcile_reduce_only_rejection.
            await self._reconcile_reduce_only_rejection(client_order_id, symbol, e)
            return False
        except OrderRejectedError as e:
            # Binance refused the order outright (it never reached the
            # book), so the outcome is certain -- record REJECTED now
            # rather than leaving it PENDING_NEW for reconciliation to
            # expire a minute later.
            logger.error(f"[REJECTED] {client_order_id} {symbol} {side} {qty}: {e}")
            async with AsyncSessionLocal() as session:
                repo = TradingRepository(session)
                order = await repo.get_order_by_client_id(client_order_id)
                await repo.update_order(client_order_id, status=OrderStatus.REJECTED, rejection_reason=str(e)[:255])
            if order is not None and order.position_id is None:
                self.position_store.clear_pending(order.bot_id, symbol, client_order_id)
            if raise_if_would_trigger and isinstance(e, OrderWouldTriggerImmediatelyError):
                raise
            return False
        except Exception as e:
            # Ambiguous outcome (timeout / network error / unexpected
            # exchange error): the order intent stays PENDING_NEW rather
            # than being dropped. resolve_stale_orders() will later ask
            # the broker directly via get_order() whether it actually went
            # through — this is the fix for the old "timeout -> silently
            # dropped, maybe it filled anyway" bug.
            logger.error(f"Broker call failed for {client_order_id}: {e}. Left PENDING_NEW for reconciliation.")
            async with AsyncSessionLocal() as session:
                repo = TradingRepository(session)
                await repo.update_order(client_order_id, review_reason=f"broker call failed: {e}")
            return False

        exchange_order_id = ack.get("exchange_order_id") or ack.get("orderId")
        async with AsyncSessionLocal() as session:
            repo = TradingRepository(session)
            current = await repo.get_order_by_client_id(client_order_id)
            update_fields = {"exchange_order_id": str(exchange_order_id) if exchange_order_id else None}
            # A concurrent execution report delivered over the broker's own
            # async fill channel (Binance's user-data-stream can deliver a
            # market order's fill before this synchronous REST call even
            # returns) may have already advanced this order past NEW.
            # Unconditionally overwriting status back to NEW here would
            # erase that progress, making the ack-derived event below look
            # like a fresh fill instead of the duplicate on_execution_report
            # relies on comparing against the CURRENT status to detect.
            # Confirmed live: this raced a position's own opening fill —
            # the resulting spurious second FILLED event was misrouted to
            # _book_exit_fill (since position_id was already set by the
            # first, real fill), closing the position at a fabricated zero
            # PnL seconds after it opened, with its just-placed SL/TP
            # brackets cancelled as a side effect.
            if current is None or current.status == OrderStatus.PENDING_NEW:
                update_fields["status"] = OrderStatus.NEW
            await repo.update_order(client_order_id, **update_fields)

        # Defensive: some acks (e.g. a real market order fill) can already
        # report a terminal status synchronously. Route it through the same
        # funnel as an async fill notification -- _apply_execution_report's
        # "status already applied" guard makes this safe even if the
        # broker later re-delivers the same status over a WS stream, as
        # long as the status write above didn't regress it first (see the
        # comment there). Calls _apply_execution_report directly, not the
        # public on_execution_report, since every caller of this method
        # already holds this (bot_id, symbol)'s lock -- see this method's
        # own docstring.
        ack_status = _map_status(ack.get("status"))
        if ack_status and ack_status not in (OrderStatus.NEW, OrderStatus.PENDING_NEW):
            event = ExecutionReportEvent(
                order_id=str(exchange_order_id) if exchange_order_id else client_order_id,
                client_order_id=client_order_id,
                symbol=symbol,
                side=OrderSide(side),
                status=ack_status,
                filled_quantity=float(ack.get("executedQty", 0) or 0),
                average_price=float(ack.get("avgPrice", 0) or 0),
            )
            await self._apply_execution_report(event)
            return ack_status not in (OrderStatus.REJECTED, OrderStatus.EXPIRED, OrderStatus.CANCELED)

        return True

    async def _reconcile_reduce_only_rejection(self, client_order_id: str, symbol: str, error: Exception) -> None:
        """
        Handles a ReduceOnlyRejectedError from _place_and_track. Confirmed
        live: without this, a stale position (its real fill/closure missed
        by this process — a dropped WS event, a manual action on the
        exchange, or a testnet account reset) retried the identical
        rejected close order roughly every 75 seconds for 26+ minutes (20
        attempts), because nothing distinguished "broker positively says
        there's nothing to reduce" from an ordinary transient failure
        worth retrying.

        Still verifies the broker's real position directly before acting
        — the rejection alone is suggestive but not proof (e.g. a
        same-tick race right after a fill) — and only auto-closes the
        local position when that check confirms it's genuinely flat.
        Otherwise this is left exactly as before: PENDING_NEW for the
        existing reconciliation/manual-review path.
        """
        async with AsyncSessionLocal() as session:
            repo = TradingRepository(session)
            order = await repo.get_order_by_client_id(client_order_id)

        if order is None or order.position_id is None:
            logger.error(
                f"ReduceOnly rejection for {client_order_id} but no matching order/position on file "
                f"-- leaving for manual review: {error}"
            )
            return

        try:
            broker_positions = await self.broker.get_positions()
        except Exception as fetch_err:
            logger.error(
                f"ReduceOnly rejection for {client_order_id} (pos={order.position_id}) but could not "
                f"confirm the broker's real position to decide how to react: {fetch_err}. "
                f"Leaving PENDING_NEW for reconciliation."
            )
            async with AsyncSessionLocal() as session:
                repo = TradingRepository(session)
                await repo.update_order(client_order_id, review_reason=f"ReduceOnly rejected, broker position check failed: {error}")
            return

        real_qty = next(
            (float(p.get("positionAmt", p.get("size", 0)) or 0) for p in broker_positions if p.get("symbol") == symbol),
            0.0,
        )
        if abs(real_qty) > 1e-9:
            # Genuinely unexpected -- the broker DOES report a position,
            # just apparently not one this specific order could reduce
            # (e.g. a same-tick race). Don't guess; this needs a human.
            logger.error(
                f"ReduceOnly rejection for {client_order_id} (pos={order.position_id}) but broker still "
                f"reports a {symbol} position ({real_qty}) -- not auto-closing. Needs manual review: {error}"
            )
            async with AsyncSessionLocal() as session:
                repo = TradingRepository(session)
                await repo.update_order(
                    client_order_id, status=OrderStatus.REJECTED,
                    review_reason=f"ReduceOnly rejected; broker still reports a position ({real_qty}) -- needs manual review: {error}",
                )
            return

        # Confirmed: the broker has no position at all for this symbol.
        # Whatever our ledger thinks is open, isn't. Most often it was closed
        # a moment ago by its own take-profit or stop-loss, whose fill hasn't
        # been applied yet -- book that real fill (or failing that, the
        # closing trades from the broker's history) rather than closing it
        # with no P&L and dropping the fill's report when it arrives (N6 in
        # SAFETY_AUDIT_2026-10-02_REVISED.md). The caller holds the lock.
        how = None
        if await self._book_exits_that_already_filled(order.position_id, symbol, exclude=client_order_id):
            how = "the position had already closed through its own exit order -- that fill is booked"
        elif await self._recover_closed_position_locked(order.position_id):
            how = "the position's close was booked from the broker's trade history"
        if how:
            logger.warning(f"[AUTO-RECONCILE] {client_order_id} (pos={order.position_id} {symbol}): reduce-only "
                           f"rejected; {how}.")
            async with AsyncSessionLocal() as session:
                await TradingRepository(session).update_order(
                    client_order_id, status=OrderStatus.REJECTED,
                    review_reason=f"ReduceOnly rejected; {how}: {error}"[:255],
                )
            return

        # Nothing explains it: close it here instead of retrying the same
        # doomed reduce-only order forever.
        message = (
            f"pos={order.position_id} {symbol} bot={order.bot_id}: ReduceOnly order rejected ({error}) "
            f"and broker confirms 0 position. Auto-closing the stale local position (no real fill/PnL "
            f"data available for however it actually closed)."
        )
        logger.critical(f"[AUTO-RECONCILE] {message}")
        await send_alert("Stale Position Auto-Closed", message)

        async with AsyncSessionLocal() as session:
            repo = TradingRepository(session)
            await repo.update_order(
                client_order_id, status=OrderStatus.REJECTED,
                review_reason=f"ReduceOnly rejected; broker confirms 0 position -- position auto-closed: {error}",
            )
            await repo.update_position(
                order.position_id, status=PositionStatus.CLOSED, closed_at=utcnow(),
                close_requested=False, close_limit_price=None,
            )

        self.position_store.remove(order.bot_id, symbol)

    async def _book_exits_that_already_filled(self, position_id: int, symbol: str, exclude: str) -> bool:
        """
        Reads back the position's exit orders still open in the ledger
        (other than `exclude`) and applies any the broker reports filled --
        a fill whose report hasn't arrived yet. True if that closed the
        position. The caller holds the position's lock.
        """
        async with AsyncSessionLocal() as session:
            rows = [o for o in await TradingRepository(session).get_open_orders(symbol=symbol)
                    if o.position_id == position_id and o.client_order_id != exclude]
        for row in rows:
            try:
                broker_state = await self.broker.get_order(symbol, row.client_order_id)
            except Exception as e:
                logger.warning(f"Couldn't read {row.client_order_id} back: {e}")
                continue
            if broker_state is None:
                continue
            event = await self._broker_state_event(row, broker_state)
            if event is not None and event.filled_quantity > (row.filled_quantity or 0.0):
                await self._apply_execution_report(event)
        async with AsyncSessionLocal() as session:
            position = await session.get(Position, position_id)
        return position is not None and position.status != PositionStatus.OPEN

    async def _cancel_and_mark(self, symbol: str, client_order_id: str, context: str) -> None:
        """
        Cancels a resting order and records how it really ended, instead of
        leaving that to the next reconciliation cycle. The caller must hold
        this order's (bot_id, symbol) lock: the outcome is applied through
        _apply_execution_report.

        The final state is read back from the broker, not assumed. A limit
        exit can fill partly (or fully) in the moment before the cancel
        lands; recording it CANCELED blind lost that fill -- its own report
        then arrived for a CANCELED row and was rejected as out-of-order, so
        the ledger kept a size Binance no longer held (N1 in
        SAFETY_AUDIT_2026-10-02_REVISED.md). OrderNotFoundError means the
        order is already gone -- cancelled, or filled -- so it's read back
        the same way.

        Any other cancel failure (rate limit exhausted, network error)
        leaves the row untouched, so the normal reconciliation loop keeps
        trying rather than this call silently giving up.
        """
        try:
            await self.broker.cancel_order(symbol, client_order_id)
        except OrderNotFoundError:
            logger.debug(f"{context} {client_order_id}: already gone (not an error) — reading back how it ended.")
        except Exception as e:
            logger.warning(f"Failed to cancel {context} {client_order_id}: {e}")
            return
        await self._settle_cancelled_order(client_order_id, context)

    async def _settle_cancelled_order(self, client_order_id: str, context: str) -> None:
        """Applies a just-cancelled order's real final state (see
        _cancel_and_mark). If it can't be read, the row is left open:
        reconciliation re-reads any order the broker no longer lists."""
        async with AsyncSessionLocal() as session:
            order = await TradingRepository(session).get_order_by_client_id(client_order_id)
        if order is None or order.status in (OrderStatus.FILLED, OrderStatus.REJECTED):
            return
        try:
            broker_state = await self.broker.get_order(order.symbol, client_order_id)
        except Exception as e:
            logger.warning(f"Cancelled {context} {client_order_id} but couldn't read how it ended ({e}); "
                           f"reconciliation will settle it.")
            return
        if broker_state is None:
            # The broker has no record of it at all: it never reached the
            # book, so nothing can have filled.
            async with AsyncSessionLocal() as session:
                await TradingRepository(session).update_order(client_order_id, status=OrderStatus.CANCELED)
            return
        event = await self._broker_state_event(order, broker_state)
        if event is None or not OrderStateMachine.is_terminal(event.status):
            return      # not reported finished yet -- its own report, or reconciliation, settles it

        if not OrderStateMachine.is_terminal(order.status):
            await self._apply_execution_report(event)
        elif event.status == OrderStatus.FILLED:
            # A row already marked EXPIRED/CANCELED (a leftover, or wrongly
            # terminalized) whose order actually filled: reopen and book it,
            # as reconciliation would.
            await self._apply_execution_report(event, allow_reconcile_reopen=True)
        else:
            if event.filled_quantity > (order.filled_quantity or 0.0):
                logger.error(
                    f"{context} {client_order_id} filled {event.filled_quantity} before it was cancelled, but its "
                    f"row was already {order.status.value} -- that part isn't booked; the position check flags "
                    f"any size difference."
                )
            async with AsyncSessionLocal() as session:
                await TradingRepository(session).update_order(client_order_id, status=event.status)

    async def _broker_state_event(self, order, broker_state: dict) -> Optional[ExecutionReportEvent]:
        """An execution report built from the broker's answer to get_order()
        for `order`, with the fee from its trades when it filled anything; None
        for a status this OMS doesn't know."""
        mapped_status = _map_status(broker_state.get("status"))
        if mapped_status is None:
            return None
        event = ExecutionReportEvent(
            order_id=str(broker_state.get("exchange_order_id") or broker_state.get("orderId") or order.exchange_order_id or ""),
            client_order_id=order.client_order_id,
            symbol=order.symbol,
            side=order.side if isinstance(order.side, OrderSide) else OrderSide(order.side),
            status=mapped_status,
            filled_quantity=float(broker_state.get("executedQty", 0) or 0),
            average_price=float(broker_state.get("avgPrice", 0) or 0),
        )
        if event.filled_quantity > 0:
            # Includes a cancelled limit order that partly filled first.
            event = await self._with_trade_fees(event, order)
        return event

    # ------------------------------------------------------------------
    # Fill / cancel / reject handling — the ONLY place position state changes
    # ------------------------------------------------------------------
    async def on_execution_report(self, event: ExecutionReportEvent) -> None:
        """
        Public entry point -- this is what's registered as the broker's
        fill callback (self.broker.set_execution_report_handler, __init__)
        and what every test/external caller should use. Learns which
        (bot_id, symbol) this event belongs to with a cheap unlocked peek
        (the actual application below re-fetches the order again once the
        lock is held, since state may have moved between the peek and the
        lock -- e.g. a concurrent reconciliation cycle already resolved
        it), then serializes the real work behind that key's lock so it
        can never interleave with a concurrent submit_entry, modify,
        close, or reconciliation pass for the same position. See the class
        docstring and _place_and_track's docstring for why internal
        callers that are already inside that lock call
        _apply_execution_report directly instead of this method.
        """
        async with AsyncSessionLocal() as session:
            repo = TradingRepository(session)
            peek = await repo.get_order_by_client_id(event.client_order_id)
        if peek is None:
            if _FORCED_CLOSE_ID.match(event.client_order_id or ""):
                await self._handle_forced_close(event)
                return
            logger.warning(f"Execution report for unknown client_order_id={event.client_order_id} — ignored.")
            return

        async with self._locks.get(peek.bot_id, peek.symbol):
            await self._apply_execution_report(event)

    async def _apply_execution_report(
        self, event: ExecutionReportEvent, *, allow_reconcile_reopen: bool = False
    ) -> None:
        """
        The actual execution-report application, factored out of
        on_execution_report so it can be called both by that lock-acquiring
        public entry point AND by callers that are already holding the
        relevant (bot_id, symbol) lock (_place_and_track's synchronous-ack
        path, _reconcile_one_order's status-mismatch path) without
        deadlocking on a non-reentrant asyncio.Lock. Never call this
        directly unless you already hold that lock.

        allow_reconcile_reopen=True (set only by _reconcile_one_order,
        which has just positively confirmed the broker's real state via a
        direct get_order() call -- never by the WS/ack event path) permits
        moving a terminal EXPIRED/CANCELED row back to NEW/PARTIALLY_FILLED/
        FILLED when the broker proves it's actually still alive. This is
        the fix for the remaining open item in S-1 of
        ORDER_LIFECYCLE_AUDIT.md ("terminal states become provisional, not
        absolute"): previously ANY wrongly-terminalized order was
        permanently unrecoverable, because OrderStateMachine.transition
        has no outgoing transitions from a terminal state and this method
        would just reject the event and return. REJECTED is deliberately
        excluded -- it came from the broker's own explicit refusal, not
        from an inference this app made, so it's far less likely to be
        spuriously wrong and reopening it is not supported.
        """
        order_snapshot = None
        new_status = None
        after_commit = None

        # A fill reported without a price (a triggered conditional order
        # whose lookup fell back to Binance's algo book, which answers
        # actualPrice="0") would book P&L at price 0. Look the real price up
        # in this account's trade history first; see _with_real_fill_price.
        if event.status in (OrderStatus.FILLED, OrderStatus.PARTIALLY_FILLED) \
                and not (event.last_filled_price or event.average_price):
            event = await self._with_real_fill_price(event)

        async with AsyncSessionLocal() as session:
            repo = TradingRepository(session)
            order = await repo.get_order_by_client_id(event.client_order_id)
            if order is None:
                logger.warning(f"Execution report for unknown client_order_id={event.client_order_id} — ignored.")
                return

            # Captured before update_order overwrites it below -- the delta
            # against this is _book_exit_partial_fill's fallback for
            # computing an incremental fill when the event itself doesn't
            # carry Binance's own last-fill quantity/price ("l"/"L").
            previous_filled_quantity = order.filled_quantity or 0.0

            current_status = order.status
            # A second (or third...) PARTIALLY_FILLED event for the SAME
            # order is a real, new trade -- not a repeat -- as long as its
            # cumulative filled_quantity has actually advanced past what's
            # already recorded. Without this carve-out, the repeat guard
            # below (written when PARTIALLY_FILLED had no handler at all)
            # would silently swallow every partial fill after the first as
            # a same-status no-op, and _book_exit_partial_fill would
            # never see them.
            is_new_partial_progress = (
                current_status == OrderStatus.PARTIALLY_FILLED
                and event.status == OrderStatus.PARTIALLY_FILLED
                and event.filled_quantity > previous_filled_quantity
            )
            if current_status == event.status and not is_new_partial_progress:
                # A synchronous broker ack (_place_and_track) can apply a
                # terminal status (e.g. FILLED) before commission is known —
                # Binance's place-order response doesn't carry it. The real
                # commission (and sometimes a more precise avg price) only
                # arrives later via the WS ORDER_TRADE_UPDATE, with the SAME
                # status. Previously that repeat was pure no-op, so the
                # commission was silently discarded and equity/PnL
                # systematically under-counted fees (confirmed live: several
                # orders sat at commission_paid=0.0 all session). Backfill it
                # here instead of re-running fill side effects a second time.
                if event.commission_paid and not order.commission_paid:
                    await repo.update_order(
                        event.client_order_id,
                        commission_paid=event.commission_paid,
                        commission_asset=event.commission_asset or order.commission_asset,
                        avg_fill_price=event.average_price or order.avg_fill_price,
                    )
                    # An entry's fee lives on its position; an exit's is
                    # netted into the position's realized_pnl (it was booked
                    # before the fee was known, so take it off now).
                    is_entry_order = (order.leg or "ENTRY") == "ENTRY" and not (order.client_order_id or "").startswith("NXS_EXIT_")
                    if order.position_id is not None and is_entry_order:
                        await session.execute(text(
                            "UPDATE positions SET commission_paid = COALESCE(commission_paid, 0) + :fee WHERE id = :id"
                        ), {"fee": event.commission_paid, "id": order.position_id})
                        await session.commit()
                    elif order.position_id is not None and current_status == OrderStatus.FILLED:
                        await session.execute(text(
                            "UPDATE positions SET realized_pnl = COALESCE(realized_pnl, 0) - :fee WHERE id = :id"
                        ), {"fee": event.commission_paid, "id": order.position_id})
                        await session.commit()
                    logger.info(
                        f"Backfilled commission for {event.client_order_id} "
                        f"from a later execution report ({current_status.value} repeat)."
                    )
                else:
                    logger.debug(f"Execution report for {event.client_order_id} repeats {current_status.value}; no-op.")
                return

            reconcile_reopened = False
            if allow_reconcile_reopen and OrderStateMachine.is_terminal(current_status):
                if not OrderStateMachine.can_reconcile_reopen(current_status, event.status):
                    logger.error(
                        f"Reconciliation cannot reopen {event.client_order_id} from "
                        f"{current_status.value} to {event.status.value} -- unsupported "
                        f"transition, leaving it as-is."
                    )
                    return
                new_status = event.status
                reconcile_reopened = True
                logger.critical(
                    f"[RECONCILE REOPEN] {event.client_order_id} was wrongly marked "
                    f"{current_status.value} in the DB -- the broker proves it is actually "
                    f"{new_status.value}. Reopening with an audit trail."
                )
                await send_alert(
                    "Order Wrongly Terminalized -- Reopened by Reconciliation",
                    f"{event.client_order_id} ({order.symbol}) was recorded as "
                    f"{current_status.value} but the broker proves it is actually "
                    f"{new_status.value}. This has now self-healed, but indicates a bug in "
                    f"whatever terminalized it in the first place -- worth investigating.",
                )
            else:
                try:
                    new_status = OrderStateMachine.transition(current_status, event.status)
                except ExecutionError as e:
                    if OrderStateMachine.is_terminal(current_status) and event.filled_quantity <= previous_filled_quantity:
                        # A late report the order's final state (read back
                        # when it was cancelled) already includes.
                        logger.debug(f"Late execution report for {event.client_order_id} already reflected: {e}")
                    else:
                        logger.error(f"Rejected out-of-order execution report for {event.client_order_id}: {e}")
                    return

            order_commission = (order.commission_paid or 0.0) + (event.commission_paid or 0.0)
            is_entry = self._is_entry_order(order)
            # A limit entry opens its position at its first fill and keeps
            # filling into it (_grow_entry_position); this is that later part.
            grows_position = is_entry and order.position_id is not None
            entry_died_after_filling = (
                new_status in (OrderStatus.REJECTED, OrderStatus.EXPIRED, OrderStatus.CANCELED)
                and is_entry and (event.filled_quantity or 0) > 0
            )
            # An exit (a limit take-profit or close) cancelled or expired after
            # filling more than is already booked -- e.g. a part filled just
            # before a TP edit cancelled it, and that fill's own report hasn't
            # been applied. That part really did reduce the position.
            exit_died_after_filling = (
                new_status in (OrderStatus.EXPIRED, OrderStatus.CANCELED) and not is_entry
                and self._incremental_fill(event, previous_filled_quantity)[0] > 0
            )
            await repo.update_order(
                event.client_order_id,
                commit=False,
                status=new_status,
                exchange_order_id=event.order_id or order.exchange_order_id,
                filled_quantity=event.filled_quantity,
                avg_fill_price=event.average_price or order.avg_fill_price,
                commission_paid=order_commission,
                commission_asset=event.commission_asset or order.commission_asset,
                rejection_reason=f"broker status {event.status.value}" if new_status == OrderStatus.REJECTED else order.rejection_reason,
                review_reason=(
                    f"reconcile-reopened from {current_status.value}: broker proves {new_status.value}"
                    if reconcile_reopened else order.review_reason
                ),
            )
            order_snapshot = order

            # The position change is written in the SAME transaction as the
            # order status. They used to be separate commits: a crash in
            # between left an order FILLED (never re-checked -- it's
            # terminal) with no position opened or closed for it.
            entry_filled_more = is_entry and (event.filled_quantity or 0.0) > previous_filled_quantity
            entry_still_working = new_status == OrderStatus.PARTIALLY_FILLED
            if is_entry and grows_position:
                if entry_filled_more:
                    after_commit = await self._grow_entry_position(
                        session, order, event, previous_filled_quantity, still_working=entry_still_working,
                    )
                elif not entry_still_working:
                    # Ended without filling more: just its reservation to release.
                    async def after_commit(order=order):
                        self.position_store.clear_entry_remainder(order.bot_id, order.symbol)
            elif is_entry and ((new_status in (OrderStatus.FILLED, OrderStatus.PARTIALLY_FILLED)) or entry_died_after_filling):
                after_commit = await self._book_entry_fill(
                    session, order, event, order_commission, still_working=entry_still_working,
                )
            elif is_entry:
                pass
            elif new_status == OrderStatus.FILLED or exit_died_after_filling:
                # (_book_exit_fill shrinks the position for a part, or
                # closes it if the part was all of it.)
                after_commit = await self._book_exit_fill(session, order, event, previous_filled_quantity)
            elif new_status == OrderStatus.PARTIALLY_FILLED:
                after_commit = await self._book_exit_partial_fill(session, order, event, previous_filled_quantity)
            await session.commit()

        # Side effects (in-memory ledger, brackets, cancelling siblings) run
        # only once the database change is durable.
        if new_status in (OrderStatus.FILLED, OrderStatus.PARTIALLY_FILLED) or entry_died_after_filling:
            if entry_died_after_filling and (
                grows_position or (order_snapshot.review_reason or "") in (
                    LIMIT_ENTRY_TIMEOUT_REASON, PARTIAL_LIMIT_ENTRY_REASON, EMERGENCY_STOP_ENTRY_REASON,
                )
            ):
                logger.info(
                    f"[LIMIT ENTRY ENDED] {event.client_order_id} ({order_snapshot.symbol}): {new_status.value} after "
                    f"filling {event.filled_quantity} of {order_snapshot.quantity} -- the position keeps that quantity."
                )
            elif entry_died_after_filling:
                logger.critical(
                    f"[PARTIAL-THEN-{new_status.value}] {event.client_order_id} ({order_snapshot.symbol}): "
                    f"entry order reached {new_status.value} after filling {event.filled_quantity} -- "
                    f"opened a position for the filled quantity instead of discarding it."
                )
                await send_alert(
                    "Entry Order Partially Filled Then Died",
                    f"{event.client_order_id} ({order_snapshot.symbol}) reached {new_status.value} after "
                    f"filling {event.filled_quantity} -- a position has been opened for that quantity "
                    f"(its SL/TP are armed right away). Verify it matches the broker's real position.",
                )
            if after_commit is not None:
                await after_commit()
        elif exit_died_after_filling:
            logger.warning(
                f"[EXIT PARTIAL THEN {new_status.value}] {event.client_order_id} ({order_snapshot.symbol}): "
                f"filled {event.filled_quantity} in all before it ended -- the unbooked part is booked now."
            )
            if after_commit is not None:
                await after_commit()
        elif new_status in (OrderStatus.REJECTED, OrderStatus.EXPIRED, OrderStatus.CANCELED):
            # (An entry that died AFTER filling some quantity was booked as a
            # position above -- discarding it would leave real exchange
            # exposure with no record in this app at all.)
            if after_commit is not None:
                await after_commit()           # a growing entry's reservation release
            log = logger.info if order_snapshot.position_id is not None else logger.warning
            log(
                f"Order {event.client_order_id} ended in {new_status.value} — "
                f"no position change (nothing marks a position open except a confirmed FILL)."
            )
            if order_snapshot.position_id is None:
                # An entry order died without ever filling -- clear its
                # pending-entry marker so is_flat() is accurate again and
                # the next signal for this bot/symbol isn't blocked. See
                # PositionStore.mark_pending/D8 in ORDER_LIFECYCLE_AUDIT.md.
                self.position_store.clear_pending(order_snapshot.bot_id, order_snapshot.symbol, order_snapshot.client_order_id)

    @staticmethod
    def _is_entry_order(order) -> bool:
        """An order that opens (or grows) a position. Its leg says so; orders
        from before the leg column fall back to "no position linked and not
        an exit id" -- no longer enough on its own, since a limit entry now
        links its position at its first fill."""
        if order.leg:
            return order.leg == "ENTRY"
        return order.position_id is None and not (order.client_order_id or "").startswith("NXS_EXIT_")

    # How long bracket resizes for a growing entry wait to batch fills: a limit
    # entry on a thin book fills in many small pieces within seconds, and each
    # resize is a place-then-cancel round trip on Binance.
    BRACKET_RESIZE_DELAY_SECONDS = 3.0

    async def _grow_entry_position(
        self, session, order, event: ExecutionReportEvent, previous_filled_quantity: float, *, still_working: bool,
    ):
        """
        More of a limit entry filled after its first fill opened the
        position: grow the position by the new part, at the order's average
        fill price, and resize its take-profit / stop-loss to match.

        Entries used to cancel their unfilled rest at the first partial fill,
        so the filled part was protected at once -- but on the demo's thin
        books nearly every entry fills in pieces, and positions came out at a
        median 10% of their intended size (4 Oct 2026: $1,172 of $7,814).
        Now the rest keeps working until it fills, times out
        (cancel_expired_limit_entries) or the position closes (its sibling
        cancel), and the position is protected from its first fill on.

        If the position closed while the entry was still filling (its
        take-profit filled), the new part opens a fresh position rather than
        growing a closed one. Runs inside the caller's transaction.
        """
        position = await session.get(Position, order.position_id)
        added = max(0.0, (event.filled_quantity or 0.0) - previous_filled_quantity)
        if position is None or position.status != PositionStatus.OPEN:
            logger.warning(
                f"[LIMIT ENTRY GROW] {order.client_order_id} ({order.symbol}): {added} more filled after position "
                f"{order.position_id} closed -- opening a new position for it."
            )
            part = event.model_copy(update={"filled_quantity": added})
            return await self._book_entry_fill(
                session, order, part, event.commission_paid or 0.0, still_working=still_working,
            )

        new_size = (position.size or 0.0) + added
        # All of the position's entry quantity comes from this one order, so
        # its average fill price is the position's average entry.
        avg_entry = event.average_price or position.avg_entry_price
        repo = TradingRepository(session)
        await repo.update_position(
            position.id, commit=False, size=new_size, avg_entry_price=avg_entry,
            commission_paid=(position.commission_paid or 0.0) + (event.commission_paid or 0.0),
        )
        remainder = self._entry_remainder_notional(order, event)

        async def after_commit():
            snap = self.position_store.get(order.bot_id, order.symbol)
            if snap is not None and snap.id == position.id:
                snap.size, snap.avg_entry_price = new_size, avg_entry
            if still_working:
                self.position_store.set_entry_remainder(order.bot_id, order.symbol, remainder, _order_side_sign(order))
            else:
                self.position_store.clear_entry_remainder(order.bot_id, order.symbol)
            logger.info(
                f"[LIMIT ENTRY GROW] pos={position.id} {order.symbol}: +{added} filled -> size {new_size} "
                f"@ avg {avg_entry} ({event.filled_quantity} of {order.quantity}"
                f"{', still working' if still_working else ''})."
            )
            self._resize_brackets_soon(position.id)
        return after_commit

    @staticmethod
    def _entry_remainder_notional(order, event: ExecutionReportEvent) -> float:
        """The approved notional still to fill on a working entry -- it keeps
        its share of the exposure caps until the entry ends."""
        left = max(0.0, (order.quantity or 0.0) - (event.filled_quantity or 0.0))
        return left * (order.price or 0.0)

    def _resize_brackets_soon(self, position_id: int) -> None:
        """Resizes the position's protective orders after a short pause,
        batching the fills that arrive meanwhile (one task per position)."""
        tasks = self._bracket_resize_tasks
        task = tasks.get(position_id)
        if task is not None and not task.done():
            return

        async def run():
            await asyncio.sleep(self.BRACKET_RESIZE_DELAY_SECONDS)
            tasks.pop(position_id, None)
            try:
                await self._resize_brackets(position_id)
            except Exception as e:
                logger.error(f"Resizing the protective orders of position {position_id} failed: {e}")

        tasks[position_id] = asyncio.create_task(run())

    async def _resize_brackets(self, position_id: int) -> None:
        """Replaces each resting take-profit / stop-loss of the position whose
        quantity no longer matches its size, at the same price
        (_update_exit_bracket's place-then-cancel)."""
        snap = next((p for p in self.position_store.all_open() if p.id == position_id), None)
        if snap is None:
            return
        async with AsyncSessionLocal() as session:
            legs = {
                o.leg: o for o in await TradingRepository(session).get_open_orders(symbol=snap.symbol)
                if o.position_id == position_id and o.leg in ("TP", "SL")
            }
        for leg, resting in legs.items():
            if abs((resting.quantity or 0.0) - abs(snap.size)) <= max(1e-12, abs(snap.size) * 1e-9):
                continue
            if leg == "TP":
                await self._update_exit_bracket(
                    position_id, resting.price, leg="TP", order_type=self._take_profit_order_type(),
                    price_field="take_profit_price", pending_field="pending_take_profit_price", resize=True,
                )
            else:
                await self._update_exit_bracket(
                    position_id, resting.price, leg="SL", order_type=OrderType.STOP_MARKET,
                    price_field="stop_loss_price", pending_field="pending_stop_loss_price", resize=True,
                )

    async def _with_real_fill_price(self, event: ExecutionReportEvent) -> ExecutionReportEvent:
        """
        The event with its price filled in from this account's trade history
        (trades whose orderId matches the event's), or unchanged if none are
        found -- callers then refuse to book P&L at price 0.
        """
        try:
            since_ms = to_epoch_ms(utcnow()) - 7 * 24 * 3600 * 1000   # Binance's maximum lookback
            trades = [t for t in await self.broker.get_account_trades(event.symbol, since_ms)
                      if str(t.get("orderId")) == str(event.order_id)]
        except Exception as e:
            logger.warning(f"Couldn't look up the fill price of {event.client_order_id}: {e}")
            return event
        qty = sum(float(t["qty"]) for t in trades)
        if qty <= 0:
            logger.warning(f"No trades found for {event.client_order_id} (order {event.order_id}) -- its fill price is unknown.")
            return event
        price = sum(float(t["qty"]) * float(t["price"]) for t in trades) / qty
        logger.warning(f"[FILL PRICE] {event.client_order_id} was reported without a price; using {price:g} from its trades.")
        return event.model_copy(update={"average_price": price})

    async def _with_trade_fees(self, event: ExecutionReportEvent, order) -> ExecutionReportEvent:
        """
        The event with the fee Binance charged for this order (from its
        trades) that isn't recorded yet, for a fill settled from the order's
        status -- which carries no fee. Without this, every exit that filled
        while the engine was down was booked fee-free (confirmed live: 53
        take-profits, $7.62 of fees missing from the ledger). Unchanged if
        the trades can't be fetched.
        """
        order_ids = {str(i) for i in (event.order_id, order.exchange_order_id) if i}
        trades = []
        for order_id in order_ids:
            try:
                trades = await self.broker.get_order_trades(event.symbol, order_id)
            except Exception as e:
                logger.warning(f"Couldn't look up the fee of {event.client_order_id} (order {order_id}): {e}")
                continue
            if trades:
                break
        fee = sum(float(t.get("commission", 0) or 0) for t in trades) - (order.commission_paid or 0.0)
        update = {"commission_paid": round(fee, 10)} if fee > 0 else {}
        qty = sum(float(t["qty"]) for t in trades)
        if qty > 0 and not event.average_price:
            update["average_price"] = sum(float(t["qty"]) * float(t["price"]) for t in trades) / qty
        return event.model_copy(update=update) if update else event

    async def _book_entry_fill(self, session, order, event: ExecutionReportEvent, entry_fee: float,
                               *, still_working: bool = False):
        """
        Opens the position for a filled entry inside the caller's transaction
        (see _apply_execution_report) -- at its first fill for a limit entry
        that keeps working (still_working; later fills grow it through
        _grow_entry_position). Returns the after-commit step: the in-memory
        ledger and the protective orders.
        """
        side = order.side if isinstance(order.side, OrderSide) else OrderSide(order.side)
        position_side = PositionSide.LONG if side == OrderSide.BUY else PositionSide.SHORT
        repo = TradingRepository(session)
        config = await repo.get_bot_config(order.bot_id)
        entry_price = event.average_price
        if not entry_price or entry_price <= 0:
            # Exposure must still be tracked; use the signal price and say so.
            entry_price = order.price
            logger.critical(f"[FILL PRICE] Entry {order.client_order_id} filled with no known price -- using the signal price {entry_price}.")
            await send_alert("Entry fill price unknown",
                             f"{order.client_order_id} ({order.symbol}) filled with no price reported; the position was "
                             f"opened at the signal price {entry_price}. Check it against Binance.")
        # entry_fee: the whole entry order's fee, accumulated over every
        # partial fill (event.commission_paid alone is just the last piece's
        # -- confirmed live: 21 positions under-stated their opening fee).
        position = await repo.create_position({
            "bot_id": order.bot_id,
            "strategy_id": order.strategy_id,
            "symbol": order.symbol,
            "side": position_side,
            "size": event.filled_quantity,
            "avg_entry_price": entry_price,
            "commission_paid": entry_fee,
            "status": PositionStatus.OPEN,
        }, commit=False)
        await repo.update_order(order.client_order_id, commit=False, position_id=position.id)
        remainder = self._entry_remainder_notional(order, event) if still_working else 0.0

        async def after_commit():
            self.position_store.upsert(position)
            # The entry resolved -- clear its pending marker (is_flat() already
            # reports False via the cache entry, but this keeps _pending tidy).
            # A still-working rest keeps reserving its share of the caps.
            self.position_store.clear_pending(order.bot_id, order.symbol, order.client_order_id)
            if still_working:
                self.position_store.set_entry_remainder(order.bot_id, order.symbol, remainder, _order_side_sign(order))
            logger.info(
                f"[POSITION OPEN] bot={position.bot_id} {position.symbol} "
                f"{position.side.value} size={position.size} @ {position.avg_entry_price}"
            )
            notify("SUCCESS", f"Position opened: {position.symbol} {position.side.value} {position.size} @ {position.avg_entry_price}")
            await self._place_exit_brackets(
                position, config,
                override_tp=order.override_take_profit_price,
                override_sl=order.override_stop_loss_price,
                signal_price=order.price,
                recompute_exits_after_fill=order.recompute_exits_after_fill,
            )
        return after_commit

    async def _place_exit_brackets(
        self,
        position: Position,
        config: dict,
        override_tp: Optional[float] = None,
        override_sl: Optional[float] = None,
        signal_price: Optional[float] = None,
        recompute_exits_after_fill: bool = False,
    ) -> None:
        """
        Computes the two protective bracket orders for a freshly-opened
        position. Most strategies leave override_tp/override_sl unset and
        get levels computed from the bot's stop_loss_pct/take_profit_pct
        config (the original behavior); a strategy that needs an exact
        price (e.g. the grid strategy's "next grid line up") can dictate
        it directly via SignalEvent instead.

        signal_price/recompute_exits_after_fill (from
        SignalEvent.recompute_exits_after_fill, carried via the order
        row -- see its own docstring) handle a strategy whose override
        prices are a PERCENTAGE move it wants preserved through entry
        slippage, not an absolute market level: when set, override_tp/
        override_sl are re-derived as that same percentage move applied
        to the position's REAL avg_entry_price instead of used verbatim.
        Confirmed live incident this fixes: GoalHunterStrategy computed a
        "+0.58% take-profit" from its signal's close price, but the real
        MARKET entry filled 4.1% higher -- so the take-profit landed
        BELOW the real entry, was immediately in-the-money for the exit
        side, and executed within 2 seconds for a $22.55 loss on what was
        sized as a 10%-target winning trade.
        """
        entry = position.avg_entry_price
        is_long = position.side == PositionSide.LONG
        exit_side = OrderSide.SELL if is_long else OrderSide.BUY

        # The level arithmetic is shared with the backtester (see its docstring).
        take_profit_price, stop_loss_price = compute_exit_levels(
            entry, is_long, config, override_tp, override_sl, signal_price, recompute_exits_after_fill,
        )
        if override_tp is not None and override_sl is not None and recompute_exits_after_fill \
                and signal_price and signal_price > 0 and entry > 0:
            logger.info(
                f"[EXIT RECOMPUTE] pos={position.id} {position.symbol}: re-anchored "
                f"TP/SL from signal price {signal_price} to real entry {entry} "
                f"(TP {override_tp:.6f} -> {take_profit_price:.6f}, "
                f"SL {override_sl:.6f} -> {stop_loss_price if stop_loss_price is None else f'{stop_loss_price:.6f}'})"
            )

        async with AsyncSessionLocal() as session:
            repo = TradingRepository(session)
            await repo.update_position(
                position.id, take_profit_price=take_profit_price, stop_loss_price=stop_loss_price
            )

        # Keep the PositionStore cache in sync — it was upserted right
        # after create_position() (before TP/SL existed) and would
        # otherwise keep serving stale None prices for the lifetime of
        # this position.
        position.take_profit_price = take_profit_price
        position.stop_loss_price = stop_loss_price
        self.position_store.upsert(position)

        oco_group = f"pos-{position.id}"
        failed_legs = []
        final_triggers: Dict[str, float] = {}
        legs_to_place = [("TP", self._take_profit_order_type(), take_profit_price)]
        if stop_loss_price is not None:
            legs_to_place.insert(0, ("SL", OrderType.STOP_MARKET, stop_loss_price))
        for leg, order_type, trigger in legs_to_place:
            # A reduce-only rejection on an earlier leg this call (or a
            # concurrent path -- though nothing else touches this fresh
            # position yet) can auto-close the position via
            # _reconcile_reduce_only_rejection; skip placing a now-pointless
            # bracket for a position that's no longer open.
            still_open = self.position_store.get(position.bot_id, position.symbol)
            if still_open is None or still_open.id != position.id:
                logger.warning(
                    f"[BRACKET SKIPPED] pos={position.id} {position.symbol} {leg}: "
                    f"position no longer open, not arming a bracket for it."
                )
                continue

            try:
                final_trigger = await self._place_bracket_leg_with_retry(
                    position, leg, order_type, exit_side, trigger, oco_group,
                )
            except _BracketClosedAtMarket:
                return  # the position is being closed; nothing left to protect
            if final_trigger is None:
                failed_legs.append(leg)
            else:
                final_triggers[leg] = final_trigger

        # A retry above may have widened a leg's trigger away from what was
        # written to the position row (and PositionStore) further up --
        # sync the ACTUAL resting price back now. Without this, the DB/
        # dashboard/PositionStore permanently disagree with what's really
        # resting on the broker for any leg that ever needed a retry.
        # Confirmed live: a position's displayed take-profit sat below its
        # real entry price (an economically invalid target for a long)
        # because the widened retry succeeded but nothing told the
        # position row the original trigger was no longer what's live.
        synced = {}
        if final_triggers.get("TP") not in (None, take_profit_price):
            synced["take_profit_price"] = final_triggers["TP"]
        if final_triggers.get("SL") not in (None, stop_loss_price):
            synced["stop_loss_price"] = final_triggers["SL"]
        if synced:
            async with AsyncSessionLocal() as session:
                repo = TradingRepository(session)
                await repo.update_position(position.id, **synced)
            for field, value in synced.items():
                setattr(position, field, value)
            self.position_store.upsert(position)
            logger.warning(
                f"[BRACKET TRIGGER SYNCED] pos={position.id} {position.symbol}: "
                f"a retry widened a leg's trigger -- position row updated to match: {synced}"
            )

        if failed_legs:
            message = (
                f"pos={position.id} {position.symbol} bot={position.bot_id}: failed to arm "
                f"{'/'.join(failed_legs)} after {self._BRACKET_LEG_MAX_ATTEMPTS} attempts each -- "
                f"position is now running with NO automatic protection on that side. "
                f"Needs immediate manual review (or wait for the naked-position guard sweep, "
                f"see OrderManager.guard_naked_positions, to retry)."
            )
            logger.critical(f"[HALF-PROTECTED POSITION] {message}")
            await send_alert("Position Missing Stop-Loss/Take-Profit", message)
        else:
            sl_desc = f"{stop_loss_price:.4f}" if stop_loss_price is not None else "disabled"
            logger.info(f"[BRACKET PLACED] pos={position.id} {position.symbol} SL={sl_desc} TP={take_profit_price:.4f}")

    # Number of attempts (including the first) to get one bracket leg
    # resting on the broker before giving up and alerting -- see
    # _place_bracket_leg_with_retry. This directly fixes D11 in
    # ORDER_LIFECYCLE_AUDIT.md: previously a failed leg (e.g. Binance
    # -2021 "would immediately trigger" because price moved past the
    # trigger between fill and placement) was never retried at all.
    # Confirmed live: 3 of 9 open positions ran with no stop-loss for
    # hours because of exactly this.
    _BRACKET_LEG_MAX_ATTEMPTS = 4

    # Fraction of the original entry-to-trigger distance added on each retry
    # after a failed placement: attempt 2 rests at 1.5x the original distance
    # from entry, attempt 3 at 2.0x, attempt 4 at 2.5x -- always further AWAY
    # from entry on the same side, never closer and never flipped. (It used to
    # compute 0.5x/1.0x/1.5x as the whole distance, so the first retry was
    # TIGHTER than the original: a retried take-profit took half the target.)
    # A rejection because price is already past the trigger is not retried at
    # all -- see _place_bracket_leg_with_retry.
    _BRACKET_LEG_WIDEN_STEP = 0.5

    async def _place_bracket_leg_with_retry(
        self,
        position: Position,
        leg: str,
        order_type: OrderType,
        exit_side: OrderSide,
        trigger: float,
        oco_group: str,
    ) -> Optional[float]:
        """
        Places one SL/TP bracket leg, retrying up to _BRACKET_LEG_MAX_ATTEMPTS
        times with the trigger progressively widened away from entry if
        the broker rejects it or the call fails outright (see
        _BRACKET_LEG_WIDEN_STEP).

        If Binance says price is already past the trigger (-2021,
        OrderWouldTriggerImmediatelyError), the level has been crossed: the
        position is closed at market right away and _BracketClosedAtMarket is
        raised. Moving a crossed stop further away would only let the loss
        grow past the configured stop; a crossed take-profit's target is
        already there to be taken. Each attempt places under a fresh id
        (base, then _R2, _R3, ...) -- the same numbered-id-family
        convention _update_exit_bracket/_flatten_position already use --
        so a dead prior attempt's DB row never blocks the next one.

        Returns the ACTUAL trigger price the leg is confirmed resting at
        (or already filled at) once successful -- which differs from the
        requested `trigger` argument whenever a retry had to widen it --
        or None if every attempt failed. Callers MUST use this returned
        price, not the original `trigger`, as positions.take_profit_price/
        stop_loss_price: previously only True/False was reported, so a
        widened retry's real price never made it back to the position row
        (or PositionStore) at all. Confirmed live: a position's displayed
        take-profit sat below its real entry price -- an economically
        invalid target for a long -- because the widened retry succeeded
        on the broker but the position row kept the original, rejected
        trigger forever. A position left with a leg unarmed after this
        returns None has no other automatic recovery except the periodic
        naked-position guard sweep (guard_naked_positions).
        """
        entry = position.avg_entry_price
        is_long = position.side == PositionSide.LONG
        original_distance = abs(entry - trigger)
        current_trigger = trigger

        for attempt in range(1, self._BRACKET_LEG_MAX_ATTEMPTS + 1):
            # Re-queried each attempt (not just incremented locally) so
            # this is correct whether this is a fresh position's first-ever
            # attempt (no existing rows) or a later re-arm by
            # guard_naked_positions on a position that already has one or
            # more dead attempts for this leg on file.
            client_order_id = await self._next_free_exit_order_id(position.id, leg)
            async with AsyncSessionLocal() as session:
                repo = TradingRepository(session)
                await repo.create_pending_order({
                    "client_order_id": client_order_id,
                    "bot_id": position.bot_id,
                    "strategy_id": position.strategy_id,
                    "symbol": position.symbol,
                    "side": exit_side,
                    "order_type": order_type,
                    "status": OrderStatus.PENDING_NEW,
                    "price": current_trigger,
                    "quantity": position.size,
                    "position_id": position.id,
                    "leg": leg,
                    "oco_group_id": oco_group,
                })

            try:
                placed = await self._place_and_track(
                    client_order_id, position.symbol, exit_side.value, order_type.value,
                    position.size, stop_price=current_trigger, reduce_only=True, oco_group=oco_group,
                    raise_if_would_trigger=True,
                )
            except OrderWouldTriggerImmediatelyError:
                await self._close_instead_of_bracket(position, leg, current_trigger)
                raise _BracketClosedAtMarket()
            if placed:
                if attempt > 1:
                    logger.warning(
                        f"[BRACKET RETRY OK] pos={position.id} {position.symbol} {leg} "
                        f"resting on attempt {attempt} @ {current_trigger:.6f}"
                    )
                return current_trigger

            # A reduce-only rejection on this attempt may have already
            # closed the position (_reconcile_reduce_only_rejection) --
            # nothing left to protect, stop retrying.
            still_open = self.position_store.get(position.bot_id, position.symbol)
            if still_open is None or still_open.id != position.id:
                logger.warning(
                    f"[BRACKET RETRY ABORTED] pos={position.id} {position.symbol} {leg}: "
                    f"position no longer open."
                )
                return None

            if attempt < self._BRACKET_LEG_MAX_ATTEMPTS:
                distance = original_distance * (1 + self._BRACKET_LEG_WIDEN_STEP * attempt)
                if leg == "SL":
                    current_trigger = (entry - distance) if is_long else (entry + distance)
                else:
                    current_trigger = (entry + distance) if is_long else (entry - distance)
                logger.warning(
                    f"[BRACKET RETRY] pos={position.id} {position.symbol} {leg} attempt {attempt} "
                    f"failed to rest -- retrying at widened trigger {current_trigger:.6f}"
                )

        return None

    async def _close_instead_of_bracket(self, position: Position, leg: str, trigger: float) -> None:
        """Price already crossed this leg's trigger -- close the position at
        market (what the leg would have done), instead of arming it."""
        what = "stop-loss" if leg == "SL" else "take-profit"
        message = (
            f"pos={position.id} {position.symbol} bot={position.bot_id}: price is already past the "
            f"{what} ({trigger:.6g}), so the order was refused -- closing the position at market instead."
        )
        logger.critical(f"[BRACKET WOULD TRIGGER] {message}")
        await send_alert(f"Position closed: {what} already crossed", message)
        snap = self.position_store.get(position.bot_id, position.symbol)
        if snap is not None and snap.id == position.id:
            await self._flatten_position(snap, ExitReason.STOP_LOSS if leg == "SL" else ExitReason.TAKE_PROFIT)

    @staticmethod
    async def _next_free_exit_order_id(position_id: int, leg: str) -> str:
        """
        The next unused client_order_id in this leg's numbered id family
        (base NXS_EXIT_{position_id}_{leg}, then _R2, _R3, ...) -- shared
        by every path that places a BRAND NEW attempt at a leg (initial
        placement, bracket-leg retry, the naked-position guard sweep), as
        opposed to _update_exit_bracket/_flatten_position's own similar
        walk, which also inspects the latest attempt's status to decide
        whether to reuse or replace it rather than always creating a new one.
        """
        base_client_order_id = IdempotencyKeyGenerator.generate_exit_order_id(position_id, leg)
        async with AsyncSessionLocal() as session:
            repo = TradingRepository(session)
            attempt = 1
            client_order_id = base_client_order_id
            while await repo.get_order_by_client_id(client_order_id) is not None:
                attempt += 1
                client_order_id = f"{base_client_order_id}_R{attempt}"
        return client_order_id

    # Matches NXS_EXIT_{position_id}_{SL|TP} with an optional _R{n} retry
    # suffix -- used by guard_naked_positions to tell which leg an open
    # exit order belongs to without matching a manual-close/timeout/
    # kill-switch exit order (NXS_EXIT_{id}_{reason}), whose reason strings
    # never end in exactly "_SL" or "_TP".
    _EXIT_LEG_PATTERN = re.compile(r"^NXS_EXIT_\d+_(SL|TP)(?:_R\d+)?$")

    @classmethod
    def _leg_from_client_order_id(cls, client_order_id: str) -> Optional[str]:
        match = cls._EXIT_LEG_PATTERN.match(client_order_id)
        return match.group(1) if match else None

    async def guard_naked_positions(self) -> None:
        """
        Periodic sweep (see trading_engine.py's _periodic_naked_position_guard,
        run every 60s) that checks every position this process believes is
        open has a live (non-terminal) SL AND TP order on file, and
        attempts to re-arm whichever leg is missing.

        This is the second half of the D11 fix in ORDER_LIFECYCLE_AUDIT.md:
        _place_exit_brackets's retry-with-widening (via
        _place_bracket_leg_with_retry) only covers a leg that fails at
        INITIAL placement time. This sweep additionally catches a leg that
        was live and later ended up dead for any other reason (wrongly
        terminalized by reconciliation, manually cancelled on the exchange,
        an un-anticipated bug in a future change) -- closing the loop so a
        half-protected position can never sit undetected indefinitely, not
        just at the moment of entry.
        """
        for snap in self.position_store.all_open():
            async with self._locks.get(snap.bot_id, snap.symbol):
                # Re-check under the lock -- the position may have closed
                # (or a race elsewhere already re-armed the leg) between
                # building this snapshot list and acquiring the lock.
                current = self.position_store.get(snap.bot_id, snap.symbol)
                if current is None or current.id != snap.id:
                    continue

                async with AsyncSessionLocal() as session:
                    repo = TradingRepository(session)
                    open_orders = await repo.get_open_orders(symbol=snap.symbol)
                    config = await repo.get_bot_config(snap.bot_id)
                    position_row = await session.get(Position, snap.id)

                if position_row is None or position_row.status != PositionStatus.OPEN:
                    continue

                legs_present = {
                    leg for leg in (
                        self._leg_from_client_order_id(o.client_order_id)
                        for o in open_orders
                        if o.position_id == snap.id
                    ) if leg is not None
                }
                # A bot with stop_loss_enabled=False has no SL by design --
                # don't flag it as "missing" and re-arm one the user
                # deliberately turned off (Create Bot's "Stop loss" toggle).
                expected_legs = ("TP",) if not bool(config.get("stop_loss_enabled", True)) else ("SL", "TP")
                missing = [leg for leg in expected_legs if leg not in legs_present]
                if not missing:
                    continue

                exit_side = OrderSide.SELL if snap.side == PositionSide.LONG.value else OrderSide.BUY
                oco_group = f"pos-{snap.id}"
                is_long = position_row.side == PositionSide.LONG
                entry = position_row.avg_entry_price

                for leg in missing:
                    trigger = position_row.stop_loss_price if leg == "SL" else position_row.take_profit_price
                    order_type = OrderType.STOP_MARKET if leg == "SL" else self._take_profit_order_type()
                    if trigger is None:
                        # No known price on file for this leg at all
                        # (shouldn't happen -- _place_exit_brackets always
                        # sets both before placing either) -- fall back to
                        # recomputing from the bot's configured percentage.
                        sl_pct = float(config.get("stop_loss_pct") or 5.0) / 100.0
                        tp_pct = float(config.get("take_profit_pct") or 10.0) / 100.0
                        if leg == "SL":
                            trigger = entry * (1 - sl_pct) if is_long else entry * (1 + sl_pct)
                        else:
                            trigger = entry * (1 + tp_pct) if is_long else entry * (1 - tp_pct)

                    logger.critical(
                        f"[NAKED POSITION GUARD] pos={snap.id} {snap.symbol} bot={snap.bot_id} "
                        f"missing {leg} -- attempting to re-arm."
                    )
                    try:
                        final_trigger = await self._place_bracket_leg_with_retry(
                            position_row, leg, order_type, exit_side, trigger, oco_group,
                        )
                    except _BracketClosedAtMarket:
                        break  # closed at market instead; no other leg to re-arm
                    if final_trigger is not None:
                        # A retry may have widened the trigger away from
                        # what was requested -- sync the position row (and
                        # PositionStore) to the ACTUAL resting price, same
                        # reason _place_exit_brackets does this. Without
                        # it, a re-armed leg here would leave the DB
                        # disagreeing with the broker exactly like the
                        # initial-placement case this guard exists to
                        # catch everything else for.
                        price_field = "stop_loss_price" if leg == "SL" else "take_profit_price"
                        if final_trigger != getattr(position_row, price_field):
                            async with AsyncSessionLocal() as session:
                                repo = TradingRepository(session)
                                await repo.update_position(position_row.id, **{price_field: final_trigger})
                            setattr(position_row, price_field, final_trigger)
                            current_snap = self.position_store.get(snap.bot_id, snap.symbol)
                            if current_snap is not None and current_snap.id == snap.id:
                                setattr(current_snap, price_field, final_trigger)
                        await send_alert(
                            "Naked Position Re-Armed",
                            f"pos={snap.id} {snap.symbol} bot={snap.bot_id}: {leg} was missing "
                            f"and has been automatically re-armed by the naked-position guard.",
                        )
                    else:
                        await send_alert(
                            "Naked Position Guard FAILED to Re-Arm",
                            f"pos={snap.id} {snap.symbol} bot={snap.bot_id}: {leg} is STILL missing "
                            f"after retry -- needs immediate manual review.",
                        )

    async def update_take_profit(self, position_id: int, new_price: float) -> None:
        """
        Replaces a position's resting TAKE_PROFIT_MARKET order with a new
        one at new_price -- the actual broker-side effect behind the
        dashboard's "Edit Take Profit" action. Never touches the sibling
        stop-loss order. Used via apps/worker/trading_engine.py's
        _poll_take_profit_update_requests. See _update_exit_bracket for
        the shared mechanics (also used by update_stop_loss).
        """
        await self._update_exit_bracket(
            position_id, new_price,
            leg="TP", order_type=self._take_profit_order_type(),
            price_field="take_profit_price", pending_field="pending_take_profit_price",
        )

    async def update_stop_loss(self, position_id: int, new_price: float) -> None:
        """
        Replaces a position's resting STOP_MARKET order with a new one at
        new_price -- the actual broker-side effect behind the dashboard's
        "Edit Stop Loss" action. Never touches the sibling take-profit
        order. Used via apps/worker/trading_engine.py's
        _poll_stop_loss_update_requests. See _update_exit_bracket for the
        shared mechanics (also used by update_take_profit).
        """
        await self._update_exit_bracket(
            position_id, new_price,
            leg="SL", order_type=OrderType.STOP_MARKET,
            price_field="stop_loss_price", pending_field="pending_stop_loss_price",
        )

    async def _update_exit_bracket(
        self,
        position_id: int,
        new_price: float,
        *,
        leg: str,
        order_type: OrderType,
        price_field: str,
        pending_field: str,
        resize: bool = False,
    ) -> None:
        """
        Shared implementation behind update_take_profit/update_stop_loss --
        and, with resize=True, _resize_brackets: the same price, for the
        position's new size (a growing limit entry). A resize that can't be
        sent is only logged; the order at the old size stays.
        replaces a position's resting bracket order for `leg` ("TP" or
        "SL") with a new one at new_price. Walks forward through that
        leg's numbered id variants (base, _R2, _R3, ...) the exact same
        way _flatten_position does for its own exit orders, so a second
        edit landing before a prior one's cancel/place has settled
        doesn't collide with the still-live previous attempt's id. Never
        touches the sibling leg -- each is tracked under its own
        `NXS_EXIT_{position_id}_{leg}` id family.

        Place-then-cancel (fixes D4/D5 in ORDER_LIFECYCLE_AUDIT.md): the
        replacement is placed and confirmed resting BEFORE the old order
        is cancelled, and the DB's desired price / pending-request flag
        are only updated once that's confirmed (_finish_exit_edit), so a
        failed replacement always leaves the old order untouched.

        A price on the wrong side of the market is refused before anything
        is sent, the same way as a Binance refusal below (_exit_price_problem).

        What happens when the replacement doesn't go through depends on
        whether the outcome is known:
          - Binance refused it (REJECTED -- e.g. -2021, price already past
            the new level): the request is cleared and the reason recorded
            on the position (_record_exit_edit_failure). Retrying the same
            price can only be refused again; it used to be resent every
            poll, indefinitely.
          - The outcome is unknown (a timeout -- the attempt stays
            PENDING_NEW): the request stays set, and later polls wait for
            reconciliation to settle that attempt before doing anything.
            If it turns out to be resting, the edit is finished from it;
            if it never reached Binance, it's retried. (Previously the next
            poll mistook the unknown attempt for a finished edit and
            cleared the request: the new price was never recorded and the
            old order never cancelled.)
        """
        snap = next((p for p in self.position_store.all_open() if p.id == position_id), None)
        if snap is None:
            logger.warning(f"update_exit_bracket[{leg}]: no open position found with id={position_id} (already closed?).")
            return

        async with self._locks.get(snap.bot_id, snap.symbol):
            # Re-check under the lock -- the position may have closed in
            # the gap between the lookup above and acquiring this key's lock.
            snap = next((p for p in self.position_store.all_open() if p.id == position_id), None)
            if snap is None:
                logger.warning(f"update_exit_bracket[{leg}]: position {position_id} closed before the lock was acquired.")
                return

            exit_side = OrderSide.SELL if snap.side == PositionSide.LONG.value else OrderSide.BUY
            base_client_order_id = IdempotencyKeyGenerator.generate_exit_order_id(position_id, leg)

            async with AsyncSessionLocal() as session:
                repo = TradingRepository(session)
                attempt = 1
                client_order_id = base_client_order_id
                existing = await repo.get_order_by_client_id(client_order_id)
                while True:
                    next_attempt = attempt + 1
                    next_id = f"{base_client_order_id}_R{next_attempt}"
                    next_existing = await repo.get_order_by_client_id(next_id)
                    if next_existing is None:
                        break
                    attempt, client_order_id, existing = next_attempt, next_id, next_existing

            if existing is not None and existing.status == OrderStatus.FILLED:
                # Already filled -- the position should already be closing via
                # _book_exit_fill; nothing sensible left to replace.
                logger.warning(f"update_exit_bracket[{leg}]: {leg} for position {position_id} already filled -- skipping replace.")
                async with AsyncSessionLocal() as session:
                    repo = TradingRepository(session)
                    await repo.update_position(position_id, **{pending_field: None})
                return

            if existing is not None and existing.status == OrderStatus.PENDING_NEW:
                # Sent, but whether it reached Binance isn't known yet.
                # Placing another now could leave two resting; wait for
                # reconciliation to settle it (see this method's docstring).
                logger.info(
                    f"update_exit_bracket[{leg}]: {existing.client_order_id} for position {position_id} "
                    f"is still unconfirmed -- waiting for reconciliation before continuing the edit."
                )
                return

            same_price = existing is not None and existing.price is not None and abs(existing.price - new_price) < 1e-9
            same_size = existing is not None and abs((existing.quantity or 0.0) - abs(snap.size)) <= max(1e-12, abs(snap.size) * 1e-9)
            if existing is not None and existing.status not in self._DEAD_ORDER_STATUSES and same_price and (same_size or not resize):
                # Already resting at the requested price (typically an
                # earlier attempt whose outcome was unknown, now confirmed) --
                # finish the edit from it.
                await self._finish_exit_edit(snap, leg, existing.client_order_id, new_price, price_field, pending_field)
                return

            problem = self._exit_price_problem(snap, leg, order_type, new_price)
            if problem and resize:
                logger.warning(f"[{leg} RESIZE SKIPPED] pos={position_id} {snap.symbol}: {problem}")
                return
            if problem:
                await self._record_exit_edit_failure(snap, leg, new_price, "", pending_field, message=problem)
                return

            if existing is None:
                new_client_order_id = client_order_id
            else:
                # The latest attempt is dead, or resting at an older price
                # (it's cancelled once the replacement is confirmed).
                attempt += 1
                new_client_order_id = f"{base_client_order_id}_R{attempt}"

            async with AsyncSessionLocal() as session:
                repo = TradingRepository(session)
                await repo.create_pending_order({
                    "client_order_id": new_client_order_id,
                    "bot_id": snap.bot_id,
                    "strategy_id": snap.strategy_id,
                    "symbol": snap.symbol,
                    "side": exit_side,
                    "order_type": order_type,
                    "status": OrderStatus.PENDING_NEW,
                    "price": new_price,
                    "quantity": abs(snap.size),
                    "position_id": position_id,
                    "leg": leg,
                    "oco_group_id": f"pos-{position_id}",
                })

            placed = await self._place_and_track(
                new_client_order_id, snap.symbol, exit_side.value, order_type.value,
                abs(snap.size), stop_price=new_price, reduce_only=True, oco_group=f"pos-{position_id}",
            )

            if not placed:
                async with AsyncSessionLocal() as session:
                    attempt_row = await TradingRepository(session).get_order_by_client_id(new_client_order_id)
                if attempt_row is not None and attempt_row.status == OrderStatus.REJECTED and resize:
                    logger.warning(f"[{leg} RESIZE REFUSED] pos={position_id} {snap.symbol}: "
                                   f"{attempt_row.rejection_reason or attempt_row.review_reason}")
                    return
                if attempt_row is not None and attempt_row.status == OrderStatus.REJECTED:
                    await self._record_exit_edit_failure(
                        snap, leg, new_price, attempt_row.rejection_reason or attempt_row.review_reason or "", pending_field,
                    )
                    return
                logger.error(
                    f"update_exit_bracket[{leg}]: replacement for position {position_id} @ {new_price} "
                    f"didn't confirm -- the existing {leg} order (if any) is untouched; the edit continues "
                    f"once reconciliation settles {new_client_order_id}."
                )
                return

            await self._finish_exit_edit(snap, leg, new_client_order_id, new_price, price_field, pending_field)

    async def _finish_exit_edit(
        self, snap: PositionSnapshot, leg: str, resting_client_order_id: str,
        new_price: float, price_field: str, pending_field: str,
    ) -> None:
        """The replacement for `leg` is confirmed resting: cancel every other
        live order of that leg for the position, record the new price and
        clear the request (and any earlier refusal notice)."""
        async with AsyncSessionLocal() as session:
            repo = TradingRepository(session)
            outdated = [
                o.client_order_id for o in await repo.get_open_orders(symbol=snap.symbol)
                if o.position_id == snap.id and o.leg == leg and o.client_order_id != resting_client_order_id
            ]
        for client_order_id in outdated:
            await self._cancel_and_mark(snap.symbol, client_order_id, f"{leg} order (replaced)")

        async with AsyncSessionLocal() as session:
            await session.execute(text(f"""
                UPDATE positions SET {price_field} = :price, {pending_field} = NULL,
                    exit_edit_errors = COALESCE(exit_edit_errors, '{{}}'::jsonb) - CAST(:leg AS TEXT), updated_at = :now
                WHERE id = :id
            """), {"price": new_price, "leg": leg, "now": utcnow(), "id": snap.id})
            await session.commit()

        # Keep the PositionStore cache in sync immediately -- the same
        # reason _place_exit_brackets updates its Position object's
        # bracket prices right after its own DB write, rather than
        # leaving this snapshot (what strategies and the dashboard read)
        # serving the old price until the next full reload.
        setattr(snap, price_field, new_price)
        logger.info(f"[{leg} UPDATED] pos={snap.id} {snap.symbol} new_{leg}={new_price:.4f}")

    def _exit_price_problem(self, snap: PositionSnapshot, leg: str, order_type: OrderType, new_price: float) -> Optional[str]:
        """Why new_price can't be sent for this leg now, or None (see
        exit_price_problem). With no current price, a trigger order still
        goes out -- Binance refuses a crossed trigger itself -- but a limit
        take-profit doesn't: nothing would stop it filling at once."""
        current = self.mark_prices.get(snap.symbol)
        if current is None and order_type == OrderType.LIMIT:
            return "The current price isn't known yet, so the take-profit wasn't moved. Try again in a moment."
        return exit_price_problem(leg, snap.side == PositionSide.LONG.value, new_price, current)

    # Plain-language reasons for the Binance codes an edit is most often
    # refused with; anything else shows Binance's own message.
    _EDIT_REFUSAL_MESSAGES = {
        -2021: "Price is already past this level.",
        -1111: "The price has too many decimal places for this coin.",
        -4164: "The order is below this coin's minimum size.",
    }

    async def _record_exit_edit_failure(
        self, snap: PositionSnapshot, leg: str, new_price: float, reason: str, pending_field: str,
        message: Optional[str] = None,
    ) -> None:
        """The edit was refused -- by Binance (`reason` is its error), or before
        sending (`message` says why): clear the request and store why on the
        position for the dashboard. The existing order is untouched."""
        code_match = re.search(r'"code"\s*:\s*(-?\d+)', reason)
        msg_match = re.search(r'"msg"\s*:\s*"([^"]*)"', reason)
        code = int(code_match.group(1)) if code_match else None
        message = message or self._EDIT_REFUSAL_MESSAGES.get(code) or (
            f"Binance refused it: {msg_match.group(1)}" if msg_match else "Binance refused it."
        )
        what = "take-profit" if leg == "TP" else "stop-loss"
        error = {"message": message, "code": code, "price": new_price, "at": utcnow().isoformat() + "Z"}
        async with AsyncSessionLocal() as session:
            await session.execute(text(f"""
                UPDATE positions SET {pending_field} = NULL,
                    exit_edit_errors = COALESCE(exit_edit_errors, '{{}}'::jsonb) || jsonb_build_object(CAST(:leg AS TEXT), CAST(:error AS JSONB)),
                    updated_at = :now
                WHERE id = :id
            """), {"leg": leg, "error": json.dumps(error), "now": utcnow(), "id": snap.id})
            await session.commit()
        detail = f" ({reason[:200]})" if reason else ""
        logger.warning(f"[{leg} EDIT REFUSED] pos={snap.id} {snap.symbol} -> {new_price}: {message}{detail}")
        notify("WARNING", f"{snap.symbol}: {what} not moved to {new_price:g} -- {message}")

    @staticmethod
    def _incremental_fill(event: ExecutionReportEvent, previous_filled_quantity: float) -> Tuple[float, float]:
        """
        Returns (fill_qty, fill_price) for the NEW portion of a fill this
        event represents. event.filled_quantity/average_price are
        CUMULATIVE across the order's whole life -- using them directly
        (as this method's callers used to) double-counts any quantity a
        prior PARTIALLY_FILLED event for the same order already booked via
        _book_exit_partial_fill.

        Prefers Binance's own last-fill fields (event.last_filled_quantity/
        _price -- "l"/"L" on ORDER_TRADE_UPDATE, precise to this exact
        trade) when available, falling back to the delta against the
        order's previously-recorded cumulative filled_quantity (paired
        with the cumulative average_price as a reasonable approximation)
        for a caller that can't supply them -- the paper broker (which
        never partial-fills, so previous_filled_quantity is always 0 and
        the delta equals the full amount) or a reconciliation event built
        from a plain get_order() status query.
        """
        if event.last_filled_quantity is not None and event.last_filled_quantity > 0:
            return event.last_filled_quantity, (event.last_filled_price or event.average_price)
        return max(0.0, event.filled_quantity - previous_filled_quantity), event.average_price

    async def _book_exit_fill(self, session, order, event: ExecutionReportEvent, previous_filled_quantity: float = 0.0):
        """
        Closes the position for a filled exit inside the caller's transaction
        (see _apply_execution_report). Returns the after-commit step: the
        in-memory ledger and cancelling the sibling bracket. If the fill's
        price is still unknown the position is left open -- the ledger check
        then books it from Binance's trade history
        (recover_closed_position) instead of at a made-up price.
        """
        position_id, symbol, bot_id = order.position_id, order.symbol, order.bot_id
        fill_qty, fill_price = self._incremental_fill(event, previous_filled_quantity)
        repo = TradingRepository(session)
        position = await session.get(Position, position_id)
        if position is None or position.status == PositionStatus.CLOSED:
            logger.warning(f"Exit fill for {order.client_order_id} references an already-closed/missing position {position_id}.")
            return None

        if not fill_price or fill_price <= 0:
            await repo.update_order(order.client_order_id, commit=False,
                                    review_reason="filled with no known price -- booked from trade history instead")

            async def price_unknown():
                message = (f"pos={position_id} {symbol}: {order.client_order_id} filled but no fill price could be found, "
                           f"so its P&L wasn't booked at a guess. The position closes from Binance's trade history "
                           f"within a few minutes (ledger check).")
                logger.critical(f"[FILL PRICE] {message}")
                await send_alert("Exit fill price unknown", message)
            return price_unknown

        is_long = position.side == PositionSide.LONG
        price_diff = (fill_price - position.avg_entry_price) if is_long else (position.avg_entry_price - fill_price)
        realized_delta = price_diff * fill_qty - (event.commission_paid or 0.0)

        size_before = position.size
        remaining = size_before - fill_qty
        if remaining > size_before * 0.001:
            # The order filled for less than the position (e.g. a partial
            # liquidation): shrink the position instead of closing it.
            await repo.update_position(
                position.id, commit=False, size=remaining,
                realized_pnl=(position.realized_pnl or 0.0) + realized_delta,
            )

            async def after_partial_close():
                snap = self.position_store.get(bot_id, symbol)
                if snap is not None and snap.id == position_id:
                    snap.size = remaining
                logger.warning(
                    f"[PARTIAL CLOSE] pos={position_id} {symbol} via {order.client_order_id}: {fill_qty} of "
                    f"{size_before} closed @ {fill_price}, {remaining} still open. realized_pnl_delta={realized_delta:.4f}"
                )
            return after_partial_close

        await repo.close_position(position.id, realized_delta, commit=False)

        async def after_commit():
            self.position_store.remove(bot_id, symbol)
            logger.info(
                f"[POSITION CLOSED] pos={position_id} {symbol} via {order.client_order_id} "
                f"realized_pnl_delta={realized_delta:.4f}"
            )
            notify("SUCCESS", f"Position closed: {symbol} (pos={position_id}) realized PnL {realized_delta:+.4f}")
            # Binance Futures has no server-side OCO for STOP_MARKET/
            # TAKE_PROFIT_MARKET pairs -- cancel the sibling leg ourselves.
            async with AsyncSessionLocal() as s:
                open_orders = await TradingRepository(s).get_open_orders(symbol=symbol)
            for sibling in (o for o in open_orders if o.position_id == position_id and o.client_order_id != order.client_order_id):
                await self._cancel_and_mark(symbol, sibling.client_order_id, "sibling bracket order")
        return after_commit

    async def _handle_forced_close(self, event: ExecutionReportEvent) -> None:
        """
        A fill from an order Binance placed itself to close a position --
        liquidation or auto-deleverage. It carries Binance's own client id,
        so it used to be dropped as "unknown", and the ledger only caught up
        minutes later through the position check. Now it's recorded as an
        exit order on the coin's position and booked like any exit fill: the
        position closes, or shrinks if only part of it was liquidated.
        """
        kind = "ADL" if event.client_order_id.startswith("adl") else "LIQUIDATION"
        what = "auto-deleveraged" if kind == "ADL" else "liquidated"
        snap = next((p for p in self.position_store.all_open() if p.symbol == event.symbol), None)
        if snap is None:
            message = (f"Binance {what} {event.filled_quantity:g} {event.symbol} ({event.client_order_id}), but the bot "
                       f"tracks no position on {event.symbol}. Anything left shows up as an untracked position.")
            logger.critical(f"[{kind}] {message}")
            await send_alert(f"Position {what} by Binance: {event.symbol}", message)
            return

        async with self._locks.get(snap.bot_id, snap.symbol):
            current = self.position_store.get(snap.bot_id, snap.symbol)
            if current is None or current.id != snap.id:
                return
            async with AsyncSessionLocal() as session:
                repo = TradingRepository(session)
                if await repo.get_order_by_client_id(event.client_order_id) is None:
                    await repo.create_pending_order({
                        "client_order_id": event.client_order_id,
                        "exchange_order_id": event.order_id,
                        "bot_id": snap.bot_id,
                        "strategy_id": snap.strategy_id,
                        "symbol": snap.symbol,
                        "side": event.side,
                        "order_type": OrderType.MARKET,
                        "status": OrderStatus.NEW,
                        "price": event.average_price or snap.avg_entry_price,
                        "quantity": event.filled_quantity,
                        "position_id": snap.id,
                        "leg": kind,
                        "review_reason": f"placed by Binance: position {what}",
                    })
            await self._apply_execution_report(event)

        message = (f"pos={snap.id} {snap.symbol} bot={snap.bot_id}: Binance {what} {event.filled_quantity:g} "
                   f"@ {event.average_price:g} ({event.client_order_id}). Booked against the position.")
        logger.critical(f"[{kind}] {message}")
        await send_alert(f"Position {what} by Binance: {snap.symbol}", message)

    async def recover_closed_position(self, snap: PositionSnapshot) -> bool:
        """
        Books the close of a position the broker reports flat but our
        ledger still has open -- an exit fill the OMS never applied.
        Confirmed live: take-profit orders wrongly marked EXPIRED (see
        _reconcile_one_order_locked) stayed live on Binance, fired, and
        their fills were dropped; six positions then sat "open" for hours
        while the naked-position guard re-placed TPs every minute.

        Finds the closing fills in the broker's own trade history since the
        position opened (execution/oms/recovery.py), books them exactly
        like _book_exit_fill would have (realized P/L net of the exit fee,
        closed at the real fill time) with a FILLED ..._RECOVERED order row
        for the audit trail, then cancels anything still resting for the
        position on either side. Returns False -- touching nothing -- when
        the fills don't account for the whole position, so a genuinely
        unexplained mismatch still goes to manual review.
        """
        async with self._locks.get(snap.bot_id, snap.symbol):
            return await self._recover_closed_position_locked(snap.id)

    async def _recover_closed_position_locked(self, position_id: int) -> bool:
        """recover_closed_position's work; the caller holds the position's lock."""
        async with AsyncSessionLocal() as session:
            position = await session.get(Position, position_id)
        if position is None or position.status != PositionStatus.OPEN or position.opened_at is None:
            return False

        side = position.side.value if hasattr(position.side, "value") else position.side
        trades = await self.broker.get_account_trades(position.symbol, to_epoch_ms(position.opened_at) - 5000)
        closing = match_closing_fills(side, float(position.size), trades)
        if closing is None:
            return False

        direction = 1.0 if side == PositionSide.LONG.value else -1.0
        realized_delta = direction * (closing.avg_price - position.avg_entry_price) * closing.quantity - closing.fee
        closed_at = utcfromtimestamp(closing.last_time_ms / 1000.0)
        exit_side = OrderSide.SELL if side == PositionSide.LONG.value else OrderSide.BUY

        async with AsyncSessionLocal() as session:
            repo = TradingRepository(session)
            await repo.create_pending_order({
                "client_order_id": IdempotencyKeyGenerator.generate_exit_order_id(position.id, "RECOVERED"),
                "exchange_order_id": ",".join(closing.order_ids)[:50],
                "bot_id": position.bot_id,
                "strategy_id": position.strategy_id,
                "symbol": position.symbol,
                "side": exit_side,
                "order_type": OrderType.MARKET,
                "status": OrderStatus.FILLED,
                "price": closing.avg_price,
                "quantity": closing.quantity,
                "filled_quantity": closing.quantity,
                "avg_fill_price": closing.avg_price,
                "commission_paid": closing.fee,
                "commission_asset": "USDT",
                "position_id": position.id,
                "leg": "RECOVERED",
                "review_reason": "exit fill recovered from broker trade history",
                "created_at": closed_at,
                "updated_at": closed_at,
            })
            await repo.close_position(position.id, realized_delta, closed_at=closed_at)
        self.position_store.remove(position.bot_id, position.symbol)
        # Still under the lock: cancelling applies each order's final state.
        await self._cancel_position_leftovers(position.id, position.symbol)

        fee_note = f" (fees in {', '.join(closing.non_usd_fee_assets)} not included)" if closing.non_usd_fee_assets else ""
        message = (
            f"pos={position.id} {position.symbol} bot={position.bot_id}: broker closed it at "
            f"{closing.avg_price:.6g} on {closed_at:%Y-%m-%d %H:%M:%S} UTC but the fill was never applied -- "
            f"booked now, realized PnL {realized_delta:+.4f}{fee_note}."
        )
        logger.warning(f"[POSITION RECOVERED] {message}")
        notify("WARNING", f"Recovered missed close: {position.symbol} (pos={position.id}) realized PnL {realized_delta:+.4f}")
        await send_alert("Missed Position Close Recovered", message)
        return True

    async def _cancel_position_leftovers(self, position_id: int, symbol: str) -> None:
        """Cancels every order still live for a closed position: DB rows in
        a non-terminal state, plus broker-side orders in the position's
        NXS_EXIT_{id}_ id family that our DB no longer tracks as open (the
        wrongly-EXPIRED ones) -- all reduce-only, but left resting they
        would act on the next position opened in the same symbol. The
        caller holds the position's lock (see _cancel_and_mark)."""
        async with AsyncSessionLocal() as session:
            repo = TradingRepository(session)
            db_open = [o for o in await repo.get_open_orders(symbol=symbol) if o.position_id == position_id]
        for order in db_open:
            await self._cancel_and_mark(symbol, order.client_order_id, "leftover order for recovered position")

        prefix = f"NXS_EXIT_{position_id}_"
        tracked = {o.client_order_id for o in db_open}
        try:
            broker_open = await self.broker.get_open_orders(symbol)
        except Exception as e:
            logger.warning(f"Could not list broker orders for {symbol} while cleaning up pos={position_id}: {e}")
            return
        for o in broker_open:
            client_order_id = o.get("clientOrderId") or o.get("client_order_id") or ""
            if client_order_id.startswith(prefix) and client_order_id not in tracked:
                await self._cancel_and_mark(symbol, client_order_id, "untracked leftover order for recovered position")

    async def _book_exit_partial_fill(self, session, order, event: ExecutionReportEvent, previous_filled_quantity: float):
        """
        Books the incremental realized PnL and position-size reduction for
        one partial fill of an exit order (a resting bracket leg or a LIMIT
        close) inside the caller's transaction, without closing the position
        -- only a cumulative FILLED does that. Returns the after-commit step
        (the in-memory ledger's size).

        Without this, a partially-filled exit left the position at its full
        original size until the remainder filled or the ledger check alerted,
        and every risk/PnL figure read a stale, overstated size meanwhile.
        """
        position_id, symbol, bot_id = order.position_id, order.symbol, order.bot_id
        fill_qty, fill_price = self._incremental_fill(event, previous_filled_quantity)

        if fill_qty <= 0 or not fill_price:
            logger.debug(f"Partial fill event for {event.client_order_id} carries no new incremental quantity or price -- no-op.")
            return None

        position = await session.get(Position, position_id)
        if position is None or position.status == PositionStatus.CLOSED:
            logger.warning(f"Partial exit fill for {event.client_order_id} references an already-closed/missing position {position_id}.")
            return None

        is_long = position.side == PositionSide.LONG
        price_diff = (fill_price - position.avg_entry_price) if is_long else (position.avg_entry_price - fill_price)
        realized_delta = price_diff * fill_qty - (event.commission_paid or 0.0)
        new_size = max(0.0, position.size - fill_qty)
        await TradingRepository(session).update_position(
            position.id, commit=False, size=new_size, realized_pnl=(position.realized_pnl or 0.0) + realized_delta,
        )

        async def after_commit():
            snap = self.position_store.get(bot_id, symbol)
            if snap is not None and snap.id == position_id:
                snap.size = new_size
            logger.info(
                f"[PARTIAL EXIT FILL] pos={position_id} {symbol} via {event.client_order_id} "
                f"filled {fill_qty} @ {fill_price} (remaining size {new_size}) realized_pnl_delta={realized_delta:.4f}"
            )
        return after_commit

    async def close_position(
        self,
        position_id: int,
        reason: ExitReason = ExitReason.MANUAL,
        limit_price: Optional[float] = None,
    ) -> None:
        """
        Closes a single open position -- the same flatten logic the
        emergency close-all uses for every position, scoped to one.
        limit_price=None places an immediate reduce-only MARKET order
        (the "Market Close Position" button); a value places a reduce-only
        LIMIT order resting at that price instead ("Limit Close Position").
        Used via apps/worker/trading_engine.py's _poll_manual_close_requests.
        """
        snap = next((p for p in self.position_store.all_open() if p.id == position_id), None)
        if snap is None:
            logger.warning(f"close_position: no open position found with id={position_id} (already closed?).")
            return
        await self._flatten_position(snap, reason, limit_price=limit_price)

    # Statuses meaning "this exit attempt is dead" -- safe to retry under
    # a fresh id, since the order genuinely no longer exists on the broker.
    _DEAD_ORDER_STATUSES = {OrderStatus.EXPIRED, OrderStatus.CANCELED, OrderStatus.REJECTED}

    # Consecutive genuine "not found" (OrderNotFoundError) results
    # required before any order is trusted as truly dead -- see
    # resolve_stale_orders(). At RECONCILE_INTERVAL_SECONDS=15s, 3 misses
    # spans ~30-45s of sustained "not found" before giving up. Applies
    # uniformly to every order type; a rate-limited or otherwise-failed
    # lookup never reaches this counter at all (see binance_rest.py's
    # OrderNotFoundError), so this is now a grace period against genuine
    # eventual-consistency lag, not the primary defense against
    # misclassified transient failures.
    _DEAD_CHECK_THRESHOLD = 3

    async def _flatten_position(
        self,
        snap: PositionSnapshot,
        reason: ExitReason,
        limit_price: Optional[float] = None,
        keep_protection: bool = False,
    ) -> None:
        """
        keep_protection=True (the emergency close-all) leaves the position's
        take-profit/stop-loss orders resting after the close is placed: they're
        cancelled by the close's own fill (_book_exit_fill cancels siblings)
        or by close-all's final sweep once Binance confirms the account flat,
        so a close that never fills doesn't leave the position unprotected.

        Place-then-cancel (fixes D4/D5 in ORDER_LIFECYCLE_AUDIT.md): the
        close order is placed and confirmed resting BEFORE any existing
        bracket or outdated same-leg order is cancelled. Previously
        brackets (and an outdated re-price attempt) were cancelled FIRST
        and the close order placed after -- so a placement failure left
        the position with no protection and no close order either. All of
        these orders are reduce_only, so briefly having the new close
        order and the still-live old ones resting together is harmless:
        Binance will not jointly reduce more than the position's actual
        size, and any resulting reduce-only rejection is already handled
        by _reconcile_reduce_only_rejection.
        """
        async with self._locks.get(snap.bot_id, snap.symbol):
            # Re-check under the lock -- the position may have already
            # closed (e.g. a bracket fill landed) between building this
            # snapshot and acquiring the lock.
            current = self.position_store.get(snap.bot_id, snap.symbol)
            if current is None or current.id != snap.id:
                logger.warning(f"_flatten_position: position {snap.id} ({snap.symbol}) already closed before the lock was acquired.")
                return
            snap = current

            exit_side = OrderSide.SELL if snap.side == PositionSide.LONG.value else OrderSide.BUY
            order_type = OrderType.LIMIT if limit_price is not None else OrderType.MARKET
            # A distinct leg suffix for the limit variant so a market-close and
            # a later limit-close request for the same position never collide
            # on the same idempotency key -- each is independently retryable.
            leg = f"{reason.value[:6]}_LMT" if limit_price is not None else reason.value[:10]
            base_client_order_id = IdempotencyKeyGenerator.generate_exit_order_id(snap.id, leg)

            # Resolve which id this attempt actually places under *before*
            # touching brackets or the broker. Previously this check ran only
            # after cancelling brackets, and matched a bracket order to cancel
            # purely by position_id -- which included this exit order's own
            # still-open row on every later re-poll of the same close request,
            # so it cancelled its own just-placed resting order a few seconds
            # after creating it, then could never retry (the id stayed
            # "already exists" forever, even once dead on the exchange).
            # Confirmed live: position 175's LIMIT close order was placed, then
            # self-cancelled next poll, then every poll after that (for hours)
            # failed to re-cancel the now-nonexistent order and gave up before
            # ever re-attempting placement -- close_requested never resolved.
            outdated_order_id = None
            async with AsyncSessionLocal() as session:
                repo = TradingRepository(session)
                # Walk forward through this leg's numbered id variants
                # (base, _R2, _R3, ...) to find the MOST RECENT attempt --
                # dead or alive -- not just the first one found. A prior bug
                # here always re-checked the base id specifically: since a
                # cancelled-but-unconfirmed base order never gets its DB
                # status updated to a terminal one on its own, every poll
                # re-detected "price mismatch" against that same permanently
                # NEW base row and placed ANOTHER replacement order, while the
                # bracket-cleanup step below (excluding only the base id)
                # cancelled the PREVIOUS cycle's replacement as if it were an
                # unrelated bracket -- churning a new real order onto the
                # exchange every ~5s. Confirmed live: 15 LIMIT orders placed
                # and cancelled for position 175 in under two minutes.
                attempt = 1
                client_order_id = base_client_order_id
                existing = await repo.get_order_by_client_id(client_order_id)
                while True:
                    next_attempt = attempt + 1
                    next_id = f"{base_client_order_id}_R{next_attempt}"
                    next_existing = await repo.get_order_by_client_id(next_id)
                    if next_existing is None:
                        break
                    attempt, client_order_id, existing = next_attempt, next_id, next_existing

                if existing is not None and existing.status in self._DEAD_ORDER_STATUSES:
                    # Latest attempt is dead -- safe to retry under a fresh id.
                    attempt += 1
                    client_order_id = f"{base_client_order_id}_R{attempt}"
                elif existing is not None:
                    # Latest attempt is still alive (PENDING_NEW/NEW/
                    # PARTIALLY_FILLED). A MARKET close, or a LIMIT close at
                    # the SAME price, is already covered -- nothing to do. A
                    # LIMIT close at a DIFFERENT price means the user re-priced
                    # the request after this order was already placed and is
                    # still resting -- it needs to be replaced, not silently
                    # left alone (or, as above, replaced every single poll).
                    same_price = limit_price is None or (
                        existing.price is not None and abs(existing.price - limit_price) < 1e-9
                    )
                    if same_price:
                        return
                    outdated_order_id = existing.client_order_id
                    attempt += 1
                    client_order_id = f"{base_client_order_id}_R{attempt}"

            async with AsyncSessionLocal() as session:
                repo = TradingRepository(session)
                await repo.create_pending_order({
                    "client_order_id": client_order_id,
                    "bot_id": snap.bot_id,
                    "strategy_id": snap.strategy_id,
                    "symbol": snap.symbol,
                    "side": exit_side,
                    "order_type": order_type,
                    "status": OrderStatus.PENDING_NEW,
                    "price": limit_price if limit_price is not None else snap.avg_entry_price,
                    "quantity": abs(snap.size),
                    "position_id": snap.id,
                    "leg": leg,
                })

            placed = await self._place_and_track(
                client_order_id, snap.symbol, exit_side.value, order_type.value,
                abs(snap.size), price=limit_price, reduce_only=True,
            )

            if not placed:
                logger.error(
                    f"_flatten_position: failed to place the close order for position {snap.id} "
                    f"({snap.symbol}) -- leaving existing brackets/outdated order untouched; "
                    f"the close request stays pending for the next poll cycle to retry."
                )
                return

            if outdated_order_id is not None:
                await self._cancel_and_mark(snap.symbol, outdated_order_id, "outdated close order (re-price)")

            async with AsyncSessionLocal() as session:
                repo = TradingRepository(session)
                open_orders = await repo.get_open_orders(symbol=snap.symbol)
                bracket_orders = [
                    o for o in open_orders
                    if o.position_id == snap.id
                    and o.client_order_id not in (outdated_order_id, client_order_id)
                ]

            for order in ([] if keep_protection else bracket_orders):
                await self._cancel_and_mark(snap.symbol, order.client_order_id, "bracket order during flatten")

            if limit_price is not None:
                logger.critical(f"[FLATTEN] pos={snap.id} {snap.symbol} closing with LIMIT @ {limit_price} due to {reason.value}")
            else:
                logger.critical(f"[FLATTEN] pos={snap.id} {snap.symbol} closing at market due to {reason.value}")

    # ------------------------------------------------------------------
    # Reconciliation — resolves orders left ambiguous by a timeout/crash
    # ------------------------------------------------------------------
    async def _release_settled_pending_markers(self) -> None:
        """
        Releases pending-entry markers whose order already has a final
        outcome -- a safety net in case a path that ends an entry's life ever
        misses clearing it. A marker whose order is still unresolved (e.g.
        Binance unreachable, so reconciliation can't tell whether it filled)
        keeps blocking a second entry for that bot, however long that takes.
        """
        stale = self.position_store.pending_markers_older_than(_PENDING_ENTRY_MAX_AGE_SECONDS)
        if not stale:
            return
        async with AsyncSessionLocal() as session:
            repo = TradingRepository(session)
            for (bot_id, symbol), client_order_id in stale:
                order = await repo.get_order_by_client_id(client_order_id)
                if order is None or OrderStateMachine.is_terminal(order.status):
                    self.position_store.clear_pending(bot_id, symbol, client_order_id)
                    logger.warning(
                        f"Released the pending-entry marker for bot={bot_id} {symbol}: "
                        f"{client_order_id} is {order.status.value if order else 'missing'}."
                    )

    async def resolve_stale_orders(self) -> None:
        await self._release_settled_pending_markers()
        async with AsyncSessionLocal() as session:
            repo = TradingRepository(session)
            # Broader than the name suggests: every still-open order past
            # the timeout, including legitimately-resting brackets -- see
            # get_orders_needing_reconciliation's docstring for why this
            # must NOT reuse get_stale_orders() (which only flags orders
            # that look abandoned, for monitor_loop's alarm). An order
            # already positively confirmed resting backs off to
            # RECONCILE_RECHECK_INTERVAL_SECONDS instead of being
            # re-verified every cycle for its entire (possibly
            # hours-long) lifetime -- see database/models/execution.py's
            # last_checked_at docstring for why that unbounded polling of
            # orders nothing was wrong with was itself the main source of
            # excess API load.
            stale = await repo.get_orders_needing_reconciliation(
                older_than_seconds=settings.STALE_ORDER_TIMEOUT_SECONDS,
                recheck_interval_seconds=settings.RECONCILE_RECHECK_INTERVAL_SECONDS,
            )

        for order in stale:
            await self._reconcile_one_order(order)

    async def _reconcile_one_order(self, order) -> None:
        """
        Positively resolves ONE order's real state against the broker and
        applies it -- the actual per-order reconciliation mechanism shared
        by two callers: resolve_stale_orders() (periodic, age-gated sweep
        over every order the DB still considers open) and
        reconcile_broker_state() (immediate re-check of a specific order
        the broker's own open-order list no longer shows, without waiting
        for resolve_stale_orders()'s own backoff cadence to get to it --
        see that method's docstring for why the extra latency matters).
        Extracted out of resolve_stale_orders() unchanged so both callers
        share one tested state-machine path rather than two that could
        drift apart.

        Runs under this order's (bot_id, symbol) lock for its entire body
        -- every DB mutation here (dead_check_count bumps, the EXPIRE
        write, and the eventual _apply_execution_report call) needs to be
        serialized against a concurrent submit_entry/modify/close/fill for
        the same position exactly like every other OrderManager mutation
        path (see the class docstring). Calls _apply_execution_report
        directly (not the public on_execution_report) since the lock is
        already held here.
        """
        async with self._locks.get(order.bot_id, order.symbol):
            await self._reconcile_one_order_locked(order)

    async def _reconcile_one_order_locked(self, order) -> None:
        try:
            broker_state = await self.broker.get_order(order.symbol, order.client_order_id)
        except Exception as e:
            # Anything reaching here means "couldn't get an answer this
            # cycle" (rate limit exhausted, network error, unexpected
            # failure) -- NOT "confirmed gone" (that's the OrderNotFoundError
            # path inside get_order(), which surfaces as broker_state is
            # None below, never as an exception). Deliberately does not
            # touch dead_check_count: a failed check is not evidence of
            # anything, and the order stays eligible for an immediate
            # recheck next cycle since last_checked_at is untouched too.
            logger.error(f"Reconciliation: get_order failed for {order.client_order_id}: {e}")
            return

        if broker_state is None:
            # get_order() only returns None when BOTH the regular and
            # algo order books positively confirmed (a real
            # OrderNotFoundError) that this order doesn't exist -- a
            # rate-limited or otherwise-failed lookup raises instead
            # (caught above), so reaching here is a genuine "Binance
            # says this isn't there" result, not a guess. Historically
            # (before that distinction existed) a single such miss was
            # trusted as proof of death, which incorrectly orphaned a
            # real position multiple times live (ETHUSDT, BCHUSDC
            # twice, BTCUSDT) whenever the miss was actually caused by
            # transient API trouble rather than a real disappearance.
            # This grace period is now cheap insurance against a rare,
            # genuine eventual-consistency lag rather than the primary
            # defense -- so it applies uniformly to every order type,
            # not just algo orders (a plain LIMIT close resting for
            # hours is just as real a "should not vanish on one miss"
            # case as a bracket order).
            new_count = order.dead_check_count + 1
            if new_count < self._DEAD_CHECK_THRESHOLD:
                logger.warning(
                    f"[RECONCILE] {order.client_order_id} not found by broker "
                    f"({new_count}/{self._DEAD_CHECK_THRESHOLD} consecutive misses) "
                    f"— not yet trusted as dead, will re-check next cycle."
                )
                async with AsyncSessionLocal() as session:
                    repo = TradingRepository(session)
                    await repo.update_order(order.client_order_id, dead_check_count=new_count)
                return

            if order.exchange_order_id:
                # Binance acknowledged this order (it has an exchange id), so
                # "never reached the exchange" is false. Confirmed live:
                # lookups occasionally answer "not found" for bracket orders
                # that are genuinely resting, and expiring them made the
                # naked-position guard stack up replacement TPs while the
                # original stayed live -- when it fired, its fill arrived
                # for an EXPIRED row and was dropped, leaving the position
                # open in our ledger but flat on Binance. Keep it open and
                # back off to the slow recheck cadence instead; a position
                # that really did close is booked by recover_closed_position.
                if new_count == self._DEAD_CHECK_THRESHOLD:
                    logger.warning(
                        f"[RECONCILE] {order.client_order_id} (exchange id {order.exchange_order_id}) not "
                        f"found by broker lookups {new_count}x -- it was acknowledged, so keeping it open."
                    )
                async with AsyncSessionLocal() as session:
                    repo = TradingRepository(session)
                    await repo.update_order(
                        order.client_order_id,
                        dead_check_count=new_count,
                        last_checked_at=utcnow(),
                        review_reason="broker lookups can't find this acknowledged order -- kept open",
                    )
                return

            logger.critical(
                f"[RECONCILE] {order.client_order_id} is stale and unknown to the broker "
                f"— likely never reached the exchange. Marking EXPIRED."
            )
            # Terminal status is required here, not just a review note --
            # get_stale_orders() only matches PENDING_NEW/NEW, so leaving
            # this order in either of those statuses forever means every
            # future reconciliation cycle re-checks the same confirmed-dead
            # order against the broker indefinitely (confirmed live: dozens
            # of these accumulating and getting re-queried every 15s).
            async with AsyncSessionLocal() as session:
                repo = TradingRepository(session)
                await repo.update_order(
                    order.client_order_id,
                    status=OrderStatus.EXPIRED,
                    dead_check_count=new_count,
                    review_reason="stale: broker has no record of this order",
                )
            if order.position_id is None:
                # An entry order that never reached the broker at all --
                # clear its pending-entry marker so is_flat() is accurate
                # again. This direct EXPIRE write bypasses
                # _apply_execution_report entirely, so it needs its own
                # clear_pending call (see D8 in ORDER_LIFECYCLE_AUDIT.md).
                self.position_store.clear_pending(order.bot_id, order.symbol, order.client_order_id)
            return

        # Positively confirmed still resting. Reset dead_check_count (a
        # prior miss, if any, was transient) AND stamp last_checked_at
        # so this order backs off to the slow RECONCILE_RECHECK_INTERVAL_SECONDS
        # cadence instead of being re-verified again next cycle -- it's
        # known-healthy right now, not ambiguous.
        # A positive answer also clears the "kept open" note an earlier run
        # of misses left on an acknowledged order -- it's confirmed now.
        cleared = {"review_reason": None} if (order.review_reason or "").startswith("broker lookups can't find") else {}
        async with AsyncSessionLocal() as session:
            repo = TradingRepository(session)
            await repo.update_order(
                order.client_order_id, dead_check_count=0, last_checked_at=utcnow(), **cleared,
            )

        mapped_status = _map_status(broker_state.get("status"))
        # Also a still-partly-filled order that has filled more since.
        more_filled = (
            mapped_status == order.status == OrderStatus.PARTIALLY_FILLED
            and float(broker_state.get("executedQty", 0) or 0) > (order.filled_quantity or 0.0)
        )
        if mapped_status and (mapped_status != order.status or more_filled):
            logger.warning(
                f"[RECONCILE] {order.client_order_id} was {order.status.value} in DB but "
                f"broker reports {mapped_status.value} — applying the real status."
            )
            event = await self._broker_state_event(order, broker_state)
            # allow_reconcile_reopen=True: this call has just positively
            # confirmed the broker's real state via get_order() above, so
            # if `order.status` was already terminal (a wrongly-EXPIRED/
            # CANCELED row) this may reopen it with an audit trail rather
            # than silently rejecting the transition -- see
            # _apply_execution_report's docstring and D2/S-1 in
            # ORDER_LIFECYCLE_AUDIT.md. Calls _apply_execution_report
            # directly (not the public on_execution_report), since this
            # method already runs under order.bot_id/order.symbol's lock
            # (see _reconcile_one_order).
            await self._apply_execution_report(event, allow_reconcile_reopen=True)

    # ------------------------------------------------------------------
    # Bidirectional broker-vs-DB order reconciliation
    # ------------------------------------------------------------------
    async def reconcile_broker_state(self) -> None:
        """
        Bidirectional sweep of the broker's own open-order book (regular +
        algo/conditional, see BinanceRestClient.get_open_orders) against
        the DB. Directly targets two gaps confirmed live, both stemming
        from the same root cause (RC-1 in ORDER_LIFECYCLE_AUDIT.md): the
        app never asked the broker what it actually has open, so it could
        only ever learn about drift by polling orders it already knew
        about, on that per-order loop's own age-gated/backoff schedule.

        Direction 1 -- the DB still considers an order open (PENDING_NEW/
        NEW/PARTIALLY_FILLED) but the broker's current open-order list no
        longer includes it: resolved immediately via the same per-order
        logic resolve_stale_orders() uses (_reconcile_one_order), instead
        of waiting for that loop's own recheck cadence. Confirmed live:
        this exact gap left several positions sitting stale for 1-4+
        minutes while repeated CRITICAL "LEDGER MISMATCH... needs manual
        review" alerts fired for something that was already resolving
        itself -- see _poll_position_reconciliation's grace period in
        trading_engine.py, which this directly shortens the need for.
        A freshly-created order (younger than _MIN_ORDER_AGE_SECONDS)
        is excluded -- it may simply not have reached the broker yet
        (create_pending_order writes the DB row before the broker call is
        even made), which is not evidence of anything.

        Direction 2 -- the broker has an order resting that the DB has no
        open row for at all: NOT auto-repaired here (safely reconstructing
        it would need to know which bot/position/leg it belongs to, which
        an untracked order doesn't carry -- see the audit's S-1/S-2
        distinction), just surfaced via a CRITICAL alert and the
        `untracked_broker_orders_detected` system flag, so it's no longer
        completely invisible to every dashboard view and every other
        reconciliation path the way it was before this method existed.
        Confirmed live: 8 conditional orders resting on Binance with zero
        DB row, invisible until this method's introduction.
        """
        try:
            broker_orders = await self.broker.get_open_orders()
        except Exception as e:
            logger.error(f"reconcile_broker_state: failed to fetch broker open orders: {e}")
            return

        broker_open_cids = {
            o.get("clientOrderId") for o in broker_orders if o.get("clientOrderId")
        }
        broker_filled = {
            o.get("clientOrderId"): float(o.get("executedQty") or 0) for o in broker_orders if o.get("clientOrderId")
        }

        async with AsyncSessionLocal() as session:
            repo = TradingRepository(session)
            db_open = await repo.get_open_orders()

        now = utcnow()
        for order in db_open:
            if order.client_order_id in broker_open_cids:
                if broker_filled[order.client_order_id] > (order.filled_quantity or 0.0):
                    # Still resting, but more of it has filled than is booked:
                    # a partial fill whose report never arrived (a dropped
                    # stream -- Binance doesn't replay those).
                    await self._reconcile_one_order(order)
                continue
            age_seconds = (now - order.created_at).total_seconds() if order.created_at else self._MIN_ORDER_AGE_SECONDS
            if age_seconds < self._MIN_ORDER_AGE_SECONDS:
                # Too fresh to judge -- the broker call for this order may
                # simply not have completed yet (the DB row is written
                # before place_order() is even called; see
                # OrderManager.submit_entry/_place_exit_brackets).
                continue
            await self._reconcile_one_order(order)

        db_open_cids = {o.client_order_id for o in db_open}
        untracked = [o for o in broker_orders if o.get("clientOrderId") not in db_open_cids]
        untracked = [o for o in untracked if not await self._repair_untracked_exit_order(o)]
        # For the Resume check: the broker's order book was read and compared.
        self.last_broker_reconcile_at = utcnow()

        async with AsyncSessionLocal() as session:
            await session.execute(text("""
                INSERT INTO system_flags (key, value)
                VALUES ('untracked_broker_orders_detected', :active)
                ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value
            """), {"active": bool(untracked)})
            await session.commit()

        for o in untracked:
            message = (
                f"{o.get('symbol')} {o.get('side')} {o.get('type')} "
                f"clientOrderId={o.get('clientOrderId')!r} status={o.get('status')} "
                f"-- resting on the broker with no matching open order in our DB."
            )
            logger.critical(f"[UNTRACKED ORDER] {message}")
            await send_alert("Untracked Broker Order Detected", message)

    async def _repair_untracked_exit_order(self, broker_order: dict) -> bool:
        """
        Resolves a broker-resting order the DB doesn't track as open when it
        is one of our own bracket legs (NXS_EXIT_{position_id}_{SL|TP}...),
        which carries enough to repair safely. Confirmed live: bracket rows
        wrongly marked EXPIRED stayed live on Binance while the naked-position
        guard placed replacements, leaving two take-profits per position.

        - position closed or gone: a leftover -- cancel it;
        - position open and another live order already covers this leg:
          a duplicate -- cancel it, keeping the tracked one;
        - position open and nothing else covers the leg: the DB row was
          wrongly terminalized -- reopen it as NEW (the broker is the
          authority on what's resting).
        Returns False for anything else, which stays an untracked-order alert.
        """
        client_order_id = broker_order.get("clientOrderId") or ""
        leg = self._leg_from_client_order_id(client_order_id)
        match = re.match(r"^NXS_EXIT_(\d+)_", client_order_id)
        if leg is None or match is None:
            return False
        position_id = int(match.group(1))
        symbol = broker_order.get("symbol")

        async with AsyncSessionLocal() as session:
            position = await session.get(Position, position_id)
            row = await TradingRepository(session).get_order_by_client_id(client_order_id)
        bot_id = position.bot_id if position is not None else (row.bot_id if row is not None else None)
        if bot_id is None:
            # Neither the position nor the order is on file: a leftover, with
            # no ledger row the cancel could change.
            logger.warning(f"[UNTRACKED ORDER] {client_order_id} rests for unknown position {position_id} -- cancelling.")
            await self._cancel_and_mark(symbol, client_order_id, "leftover exit order for an unknown position")
            return True

        # Under the position's lock (this sweep runs outside it): a cancel
        # applies the order's final state, and a fill or edit may be under way.
        async with self._locks.get(bot_id, symbol):
            async with AsyncSessionLocal() as session:
                repo = TradingRepository(session)
                position = await session.get(Position, position_id)
                row = await repo.get_order_by_client_id(client_order_id)
                db_open = await repo.get_open_orders(symbol=symbol)
            return await self._repair_untracked_exit_order_locked(
                client_order_id, symbol, leg, position_id, position, row, db_open,
            )

    async def _repair_untracked_exit_order_locked(
        self, client_order_id: str, symbol: str, leg: str, position_id: int, position, row, db_open,
    ) -> bool:
        if position is None or position.status != PositionStatus.OPEN:
            logger.warning(f"[UNTRACKED ORDER] {client_order_id} rests for closed position {position_id} -- cancelling.")
            await self._cancel_and_mark(symbol, client_order_id, "leftover exit order for a closed position")
            return True

        if row is not None and not OrderStateMachine.is_terminal(row.status):
            return True     # tracked as open again since the sweep's snapshot -- nothing to repair

        covering = [
            o for o in db_open
            if o.position_id == position_id and o.client_order_id != client_order_id
            and self._leg_from_client_order_id(o.client_order_id) == leg
        ]
        if covering:
            logger.warning(
                f"[UNTRACKED ORDER] {client_order_id} duplicates {covering[0].client_order_id} "
                f"for pos={position_id} {leg} -- cancelling the duplicate."
            )
            await self._cancel_and_mark(symbol, client_order_id, f"duplicate {leg} order")
            return True

        if row is None or not OrderStateMachine.can_reconcile_reopen(row.status, OrderStatus.NEW):
            # No row to reopen, or one that is FILLED or REJECTED while the
            # broker shows the order resting -- a contradiction for a human,
            # not something to overwrite: left to the untracked-order alert.
            return False
        async with AsyncSessionLocal() as session:
            repo = TradingRepository(session)
            await repo.update_order(
                client_order_id, status=OrderStatus.NEW, dead_check_count=0, last_checked_at=utcnow(),
                review_reason="reopened: found resting on the broker after being marked terminal",
            )
        logger.warning(f"[UNTRACKED ORDER] {client_order_id} is resting on the broker -- reopened its DB row as NEW.")
        return True

    # Minimum age (seconds) before an order missing from the broker's open
    # set is trusted as evidence of anything, in reconcile_broker_state's
    # Direction 1 -- see its docstring.
    _MIN_ORDER_AGE_SECONDS = 10
