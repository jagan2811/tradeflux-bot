import asyncio
import inspect
import json
import os
import statistics
import time
from collections import deque
from typing import Dict, List, Optional, Tuple

import asyncpg
import httpx
from sqlalchemy import text

from core.config.settings import settings
from core.time_utils import utcnow, utcfromtimestamp, to_epoch_ms
from core.logging import setup_logger, enable_dashboard_notifications
from core.exceptions import ConfigurationError, DataQualityError
from core.models.events import CandleEvent, SignalEvent
from core.models.enums import ExitReason, OrderSide
from core.singleton_lock import claim_singleton, heartbeat_loop, watch_heartbeat
from core.task_supervisor import TaskSupervisor
from core.alerting import flush_alerts, require_alerts_in_live_mode, run_alert_worker, send_alert

from database.connection import AsyncSessionLocal
from risk.beta_tracker import BetaTracker
from core.healthchecks import PING_EVERY_SECONDS, HealthcheckPinger, engine_problem

from market_data.adapters.binance_ws import BinanceWebSocketAdapter
from market_data.adapters.binance_symbol_validator import symbol_exists_on_binance
from market_data.adapters.binance_klines import fetch_closed_klines
from market_data.ingestion.quality_guard import DataQualityGuard
from market_data.ingestion.aggregator import EventAggregator

from database.repository import TradingRepository
from database.signal_store import SignalRecorder

from features.feature_engine import FeatureEngine
from strategies.base_strategy import BaseStrategy
from strategies.registry import StrategyRegistry

from risk.risk_manager import RiskManager
from risk.limits import (
    RISK_SETTING_BOUNDS, RiskEngine, check_env_limits, is_mainnet, require_mainnet_confirmation, risk_settings_problem,
)
from risk import emergency_events, peak_drawdown, reserved_margin
from risk.kill_switch import EmergencyKillSwitch

from execution.brokers.factory import create_broker
from execution.brokers.paper_broker import PaperBrokerClient
from execution.oms.position_store import PositionStore, PositionSnapshot
from execution.oms.order_manager import OrderManager

logger = setup_logger("TradingEngine")

# Internal dashboard tick pushes are throttled to this interval per symbol —
# previously every single WS tick triggered a fresh HTTP round trip.
_TICK_BROADCAST_INTERVAL_SECONDS = 0.5

# How often the latest live tick price of every coin is written to the
# live_prices table (read by the API's position views and the drawdown
# fallback), all coins in one write -- see _write_live_prices.
_LIVE_PRICE_DB_WRITE_INTERVAL_SECONDS = 2.0

# Dashboard pushes (ticks, signals, logs) waiting for _publish_to_dashboard,
# and how long one may take. They're best-effort: a full queue drops the push
# rather than slowing the market-data handler or the signal worker.
_DASHBOARD_QUEUE_SIZE = 1000
_DASHBOARD_PUSH_TIMEOUT_SECONDS = 2.0

# Every strategy class this engine knows how to run, keyed by the
# strategy_id stored in the `bots` table (database/models/bot.py). Used
# by load_bots_from_db() below to turn a DB row into a live strategy
# instance -- mirrors apps/api/api_server.py's _STRATEGY_PARAM_FIELDS,
# which validates a Create Bot request against the same set of classes.
# Every strategy the engine can run: the shared registry, so a strategy
# added there (and offered by Create Bot) is runnable here too. This used
# to be a separate copy, and GOAL_HUNTER_TRAILING_V1 was never added to it:
# bots on that strategy were skipped as unknown while showing Running.
STRATEGY_CLASSES = StrategyRegistry.classes()


# Subscribed purely so the dashboard's ticker bar can show real prices for
# a few coins beyond what the bots trade -- no strategy is registered for
# them, so FeatureEngine.process_candle's per-strategy symbol match just
# skips their candles harmlessly.
WATCHLIST_ONLY_SYMBOLS = ["BNBUSDT", "XRPUSDT", "DOGEUSDT", "ADAUSDT", "LINKUSDT"]

# How often the running engine re-reads the `bots` table to pick up bots
# created, deleted or edited from the dashboard.
_BOT_ROSTER_POLL_SECONDS = 30

# The dashboard's bot-to-Binance latency: a ping every 15 s, shown as the
# median of the last 5 so one slow round trip doesn't make the figure jump.
_BINANCE_LATENCY_INTERVAL_SECONDS = 15
_BINANCE_LATENCY_SAMPLES = 5

# Why entries are refused from the engine's start until _load_risk_limits
# has read the Risk tab's limits.
_RISK_SETTINGS_NOT_READ = "risk settings haven't been read from the database yet"

# 1m candles replayed into a newly loaded strategy. Goal Hunter keeps 150
# bars of history (max lookback 50 x 3); 200 covers every strategy here.
_WARMUP_CANDLES = 200
_WARMUP_CONCURRENCY = 5
# A fill-in fetches a few candles per coin (weight 1 each); it runs alongside
# live trading, so it should finish in seconds, not minutes.
_BACKFILL_CONCURRENCY = 10


async def fetch_bot_rows() -> list:
    async with AsyncSessionLocal() as session:
        return list((await session.execute(
            text("SELECT id, symbol, strategy_id, strategy_params FROM bots ORDER BY id")
        )).mappings().fetchall())


def bot_signature(row) -> Tuple[str, str, str]:
    """What a loaded strategy was built from -- a change means rebuild it."""
    return (row["symbol"], row["strategy_id"], json.dumps(row["strategy_params"] or {}, sort_keys=True, default=str))


def plan_roster_changes(loaded: Dict[int, Tuple[str, str, str]], rows: list) -> Tuple[list, List[int]]:
    """
    Pure diff between the engine's loaded bots ({bot_id: bot_signature})
    and the current `bots` rows. Returns (rows_to_load, bot_ids_to_drop);
    a bot whose symbol, strategy or params changed appears in both, so it
    is rebuilt fresh rather than mutated in place.
    """
    current = {row["id"]: row for row in rows}
    to_drop = [
        bot_id for bot_id, sig in loaded.items()
        if bot_id not in current or bot_signature(current[bot_id]) != sig
    ]
    to_load = [
        row for bot_id, row in current.items()
        if bot_id not in loaded or bot_id in to_drop
    ]
    return to_load, to_drop


def build_strategy(row) -> Optional[BaseStrategy]:
    cls = STRATEGY_CLASSES.get(row["strategy_id"])
    if cls is None:
        logger.warning(f"Bot {row['id']} ({row['symbol']}) has unknown strategy_id '{row['strategy_id']}' -- skipped.")
        return None

    # Filter strategy_params against this class's actual constructor
    # signature -- defense in depth against a stale/garbage key in the
    # JSON column (e.g. left over from a strategy_id that was later
    # changed) raising a TypeError at startup instead of just being
    # ignored, the same permissive handling api_server.py's Create Bot
    # endpoint already applies before writing that column.
    accepted = set(inspect.signature(cls.__init__).parameters)
    raw_params = row["strategy_params"] or {}
    params = {k: v for k, v in raw_params.items() if k in accepted}
    try:
        strategy = cls(strategy_id=row["strategy_id"], symbol=row["symbol"], bot_id=row["id"], **params)
    except Exception as e:
        logger.error(f"Bot {row['id']} ({row['symbol']}) could not be built: {e} -- skipped.")
        return None
    strategy.roster_signature = bot_signature(row)
    strategy.loaded_at = utcnow()
    strategy.warmed = False
    # Fail closed until the bot's own state has been read: paused until its
    # bot_status row says otherwise (_apply_bot_statuses), and -- for a
    # strategy sized from bot_configs -- not traded until those settings have
    # been read (_load_strategy_config). Both used to start permissive: a
    # Stopped bot ran, on class-default sizing, until the first polls landed.
    strategy.is_paused = True
    strategy.config_loaded = not hasattr(strategy, "refresh_config")
    return strategy


async def _load_strategy_config(strategy: BaseStrategy) -> None:
    """Re-reads a strategy's bot settings. config_loaded becomes True once
    they've been read for its bot -- a bot with no bot_configs row keeps the
    class defaults (e.g. Goal Hunter's $10,000 investment_amount), which
    _process_signal won't trade on."""
    await strategy.refresh_config()
    if (getattr(strategy, "config", None) or {}).get("bot_id") == strategy.bot_id:
        strategy.config_loaded = True


async def load_bots_from_db() -> List[BaseStrategy]:
    """
    Builds the live strategy roster from the `bots` table instead of a
    hardcoded list. This is the startup load; after that
    TradingEngine._poll_bot_roster keeps the running engine in step with
    bots created, deleted or edited from the dashboard.
    """
    strategies = [build_strategy(row) for row in await fetch_bot_rows()]
    return [s for s in strategies if s is not None]


def _compute_position_mismatches(
    open_snaps: List[PositionSnapshot],
    broker_qty_by_symbol: Dict[str, float],
) -> Dict[int, Tuple[PositionSnapshot, float, float]]:
    """
    Pure comparison step for _poll_position_reconciliation: for every
    position we think is open, compares our tracked quantity (signed by
    side) against the broker's reported quantity for that symbol (0.0 if
    the broker shows nothing at all), within a small relative tolerance
    to absorb float noise. Kept free of any I/O (DB, broker calls,
    logging, alerting) specifically so this comparison logic -- including
    the tolerance handling -- is unit-testable without constructing a
    full TradingEngine (which needs a DB connection, WS adapters, etc. at
    construction time).

    Returns {position_id: (snapshot, our_signed_qty, broker_qty)} for
    every mismatch found.
    """
    mismatches: Dict[int, Tuple[PositionSnapshot, float, float]] = {}
    for snap in open_snaps:
        our_qty = snap.size if snap.side == "LONG" else -snap.size
        real_qty = broker_qty_by_symbol.get(snap.symbol, 0.0)
        tolerance = max(0.001, abs(our_qty) * 0.01)
        if abs(our_qty - real_qty) > tolerance:
            mismatches[snap.id] = (snap, our_qty, real_qty)
    return mismatches


def _update_mismatch_streaks(
    mismatched_ids: set,
    streaks: Dict[int, int],
) -> Dict[int, int]:
    """
    Pure bookkeeping step for _poll_position_reconciliation's grace
    period: returns a NEW streak dict with every currently-mismatched
    position's consecutive-check count incremented, and every
    no-longer-mismatched position dropped entirely (resolved, whether by
    the order-level reconciliation loop catching up or the position
    closing outright). Kept free of I/O so the grace-period threshold
    behavior (see settings.POSITION_MISMATCH_ALERT_AFTER_CHECKS) is
    unit-testable in isolation.
    """
    return {pos_id: streaks.get(pos_id, 0) + 1 for pos_id in mismatched_ids}


# The trailing ratchet and dynamic sizing live in risk/position_rules.py,
# shared with the backtester; imported under their historical names.
from risk.position_rules import (  # noqa: E402
    STRATEGY_CAPITAL_ENVELOPE_PCT as _STRATEGY_CAPITAL_ENVELOPE_PCT,
    compute_dynamic_investment_amount as _compute_dynamic_investment_amount,
    compute_trailing_stop_update as _compute_trailing_stop_update,
)


class TradingEngine:
    """
    The main asynchronous worker loop that coordinates market data ingestion,
    strategy evaluation, risk management, and order execution.

    Order/position state is never mutated here directly — everything goes
    through OrderManager (execution/oms/order_manager.py), which is the
    only place a fill is allowed to open or close a position.
    """
    def __init__(self, symbols: List[str], active_strategies: List[BaseStrategy], watchlist_only_symbols: Optional[List[str]] = None):
        self.symbols = symbols
        self._watchlist_only_symbols = list(watchlist_only_symbols or [])
        self.is_running = False

        # Shared, updated on every tick, read by OrderManager for
        # aggregate-exposure risk checks (mark-to-market notional).
        self.mark_prices: Dict[str, float] = {}

        # 1. Market Data
        self.aggregator = EventAggregator(batch_size=50)
        self.ws_adapter = BinanceWebSocketAdapter(symbols=self.symbols)
        self.quality_guard = DataQualityGuard()

        # 2. Features & Strategies
        #    Built by load_bots_from_db() below from the `bots` table
        #    (database/models/bot.py) -- not hardcoded here -- so a bot
        #    created/deleted from the dashboard's Create Bot screen takes
        #    effect on this engine's next restart without a code change.
        #    bot_id matches the id in the `bots` table and bot_status table.
        self.active_strategies: List[BaseStrategy] = active_strategies
        # Fast lookup: bot_id → strategy instance
        self._bot_map: Dict[int, BaseStrategy] = {
            s.bot_id: s for s in self.active_strategies
        }
        self.feature_engine = FeatureEngine(active_strategies=self.active_strategies)

        # 3. Broker (paper unless settings.TRADING_MODE == "live"), OMS & Risk
        self.broker = create_broker(settings)

        self.position_store = PositionStore()
        for strategy in self.active_strategies:
            strategy.position_store = self.position_store

        self.kill_switch = EmergencyKillSwitch(rest_client=self.broker)
        self.risk_manager = RiskManager(
            limits=RiskEngine(
                max_notional_per_order_pct=settings.MAX_NOTIONAL_PER_ORDER_PCT,
                max_daily_drawdown_pct=settings.MAX_DAILY_DRAWDOWN_PCT,
                max_concurrent_positions=settings.MAX_CONCURRENT_POSITIONS,
                max_aggregate_notional_pct=settings.MAX_AGGREGATE_NOTIONAL_PCT,
            ),
            kill_switch=self.kill_switch,
        )
        self.order_manager = OrderManager(
            broker=self.broker,
            risk_manager=self.risk_manager,
            position_store=self.position_store,
            mark_prices=self.mark_prices,
        )
        # No entries until the Risk tab's limits are read and valid (_load_risk_limits).
        self.order_manager.risk_settings_block_reason = _RISK_SETTINGS_NOT_READ
        # Late-bound to break the constructor cycle kill_switch -> order_manager -> risk_manager -> kill_switch.
        self.kill_switch.attach_order_manager(self.order_manager)
        # Betas for the BTC-weighted exposure cap. Only fetched while the cap
        # is on (started by _poll_order_execution) -- it costs public API calls.
        self.beta_tracker = BetaTracker(settings.binance_rest_base, lambda: [s.symbol for s in self._bot_map.values()])
        self.order_manager.beta_tracker = self.beta_tracker
        self._beta_task: Optional[asyncio.Task] = None
        # Outside-in uptime check (core/healthchecks.py): pinged while candles
        # arrive and broker reconciliation succeeds.
        self._healthcheck = HealthcheckPinger("trading engine", settings.HEALTHCHECK_ENGINE_URL)
        self._started_monotonic = time.monotonic()
        self._last_candle_at: Optional[float] = None

        # Every evaluated signal, batched into the `signals` table for the
        # Signal Analytics tab (database/signal_store.py).
        self.signal_recorder = SignalRecorder()
        # Signals waiting for _signal_worker (see handle_message). Bounded so a
        # stuck worker can't grow it without limit; a full queue drops with a reason.
        self._signal_queue: asyncio.Queue = asyncio.Queue(maxsize=1000)
        # Live closed candles held per coin while that coin's missed candles
        # are being filled in after a reconnect (_on_market_data_reconnected),
        # so a strategy never sees a newer candle before the ones it missed.
        self._held_candles: Dict[str, List[CandleEvent]] = {}
        self._backfill_locks: Dict[str, asyncio.Lock] = {}
        self._backfill_tasks: set = set()

        self._http_client: Optional[httpx.AsyncClient] = None
        self._last_tick_broadcast: Dict[str, float] = {}
        # Pushes for _publish_to_dashboard, and the newest tick price per coin
        # not yet written by _write_live_prices.
        self._dashboard_queue: asyncio.Queue = asyncio.Queue(maxsize=_DASHBOARD_QUEUE_SIZE)
        self._unwritten_live_prices: Dict[str, float] = {}

        # position_id -> consecutive-mismatch count, for
        # _poll_position_reconciliation's grace period -- see
        # _update_mismatch_streaks and settings.POSITION_MISMATCH_ALERT_AFTER_CHECKS.
        self._position_mismatch_streaks: Dict[int, int] = {}
        # Set while _resync_with_broker runs.
        self._resync_running = False
        # Every background loop start() runs, restarted (and alerted on) if
        # it ever ends while the engine runs -- see core/task_supervisor.py.
        self._loops = TaskSupervisor("trading_engine", lambda: self.is_running)
        # symbol -> consecutive position checks it was seen untracked on
        # Binance (see _check_untracked_positions).
        self._untracked_streaks: Dict[str, int] = {}
        # Binance account settings the bot can't trade with -- see _check_account_modes.
        self._account_problems: List[dict] = []
        # Bot-to-Binance round trips (ms), newest last -- see _measure_binance_latency.
        self._binance_latency_samples: deque = deque(maxlen=_BINANCE_LATENCY_SAMPLES)

        # Dashboard-adjustable, polled from system_settings (see
        # _poll_min_signal_confidence) so moving the Risk tab's slider
        # takes effect without restarting this process -- falls back to
        # the .env default until the first successful poll.
        self.min_signal_confidence = settings.MIN_SIGNAL_CONFIDENCE

        # Global long-only/long+short gate, polled from system_flags (see
        # _poll_allow_short_positions) -- long-only (False) until the
        # dashboard's Risk tab toggle turns it on.
        self.allow_short_positions = settings.ALLOW_SHORT_POSITIONS

        # Dynamic position sizing: off by default (every bot keeps using
        # its own manually-set bot_configs.investment_amount). See
        # _poll_dynamic_sizing and _sync_strategy_configs's override.
        self.dynamic_sizing_enabled = False

    # ------------------------------------------------------------------
    # Internal dashboard notifications (best-effort, never blocks trading)
    # ------------------------------------------------------------------
    async def _post_internal(self, path: str, json_body: dict) -> None:
        """Queues a push to the dashboard and returns at once: the market-data
        handler and the signal worker used to await each one (10 s timeout),
        so a slow API stalled ticks, candles and entries for every coin (#14
        in SAFETY_AUDIT_2026-10-02_REVISED.md). A full queue drops it."""
        try:
            self._dashboard_queue.put_nowait((path, json_body))
        except asyncio.QueueFull:
            logger.debug(f"Dashboard push to {path} dropped: queue full.")

    async def _publish_to_dashboard(self) -> None:
        """Sends queued dashboard pushes one at a time (a background loop)."""
        if self._http_client is None:
            self._http_client = httpx.AsyncClient(
                base_url=settings.INTERNAL_API_BASE_URL, timeout=_DASHBOARD_PUSH_TIMEOUT_SECONDS,
                # /api/internal/* needs this instead of a dashboard login (apps/api/auth_gate.py).
                headers={"X-Internal-Token": settings.INTERNAL_API_KEY},
            )
        while self.is_running:
            path, json_body = await self._dashboard_queue.get()
            try:
                await self._http_client.post(path, json=json_body)
            except Exception as e:
                logger.debug(f"Internal API push to {path} failed (non-critical, dashboard-only): {e}")
            finally:
                self._dashboard_queue.task_done()

    async def _maybe_broadcast_tick(self, symbol: str, price: float, change_pct: float) -> None:
        now = time.monotonic()
        last = self._last_tick_broadcast.get(symbol, 0.0)
        if now - last < _TICK_BROADCAST_INTERVAL_SECONDS:
            return
        self._last_tick_broadcast[symbol] = now
        await self._post_internal("/api/internal/tick", {"symbol": symbol, "price": price, "change_pct": change_pct})

    def _note_live_price(self, symbol: str, price: float) -> None:
        """Keeps the newest tick price for _write_live_prices -- nothing is
        awaited on the market-data path (it used to write each coin to the
        database inline, up to every 2 s per coin)."""
        self._unwritten_live_prices[symbol] = price

    async def _write_live_prices(self) -> None:
        """
        Every _LIVE_PRICE_DB_WRITE_INTERVAL_SECONDS, upserts the newest tick
        price of every coin that ticked into live_prices, in one write -- read
        by the API's position views and the monitor's drawdown fallback.
        Best-effort: a failed write keeps the prices for the next one.
        """
        while self.is_running:
            await asyncio.sleep(_LIVE_PRICE_DB_WRITE_INTERVAL_SECONDS)
            if not self._unwritten_live_prices:
                continue
            prices, self._unwritten_live_prices = self._unwritten_live_prices, {}
            try:
                async with AsyncSessionLocal() as session:
                    await session.execute(text("""
                        INSERT INTO live_prices (symbol, price, updated_at)
                        VALUES (:symbol, :price, NOW())
                        ON CONFLICT (symbol) DO UPDATE SET price = EXCLUDED.price, updated_at = EXCLUDED.updated_at
                    """), [{"symbol": symbol, "price": price} for symbol, price in prices.items()])
                    await session.commit()
            except Exception as e:
                logger.debug(f"Writing live prices failed (retried next round): {e}")
                self._unwritten_live_prices = {**prices, **self._unwritten_live_prices}

    async def _notify_signal(self, signal: SignalEvent, traded: bool) -> None:
        await self._post_internal("/api/internal/log", {
            "level": "SIGNAL",
            "message": (
                f"{signal.symbol} {signal.side.value} {signal.suggested_quantity} "
                f"@ ${signal.suggested_price} (confidence {signal.confidence:.0%})"
                + ("" if traded else " -- SKIPPED, below confidence threshold")
            ),
        })
        await self._post_internal("/api/internal/signal", {
            "symbol":     signal.symbol,
            "side":       signal.side.value,
            "strategy":   signal.strategy_id,
            "price":      signal.suggested_price or 0.0,
            "confidence": signal.confidence,
            "traded":     traded,
        })

    # ------------------------------------------------------------------
    # EMERGENCY STOP  (requests written by the API / drawdown monitor --
    # see risk/emergency_events.py; carried out by risk/kill_switch.py)
    # ------------------------------------------------------------------
    async def _sync_kill_switch_flag(self) -> None:
        """Copies the database's entry block into the engine. Only ever blocks
        or unblocks entries -- it never closes anything on its own, so a restart
        while stopped doesn't re-run a close-all (unfinished requests are
        resumed by _emergency_loop instead)."""
        async with AsyncSessionLocal() as session:
            active = await emergency_events.kill_switch_flag(session)
        if active and not self.kill_switch.is_active:
            logger.critical("[EMERGENCY] Entry block is set -- new entries stopped.")
        elif not active and self.kill_switch.is_active:
            logger.warning("[EMERGENCY] Entry block lifted.")
        self.kill_switch.is_active = active

    async def _listen_for_emergency_requests(self, wake: asyncio.Event) -> None:
        """
        Holds a LISTEN connection so a request wakes _emergency_loop within
        milliseconds instead of on its next 5 s poll. Best-effort: if the
        connection can't be made or drops, the poll still picks requests up.
        """
        while self.is_running:
            conn = None
            try:
                conn = await asyncpg.connect(
                    host=settings.DB_HOST, port=settings.DB_PORT, user=settings.DB_USER,
                    password=settings.DB_PASSWORD, database=settings.DB_NAME,
                )
                await conn.add_listener(emergency_events.CHANNEL, lambda *_: wake.set())
                logger.info("Listening for emergency requests.")
                while self.is_running:
                    await asyncio.sleep(15)
                    await conn.fetchval("SELECT 1")  # notices a dropped connection
            except Exception as e:
                logger.warning(f"Emergency-request listener unavailable, relying on the 5 s poll: {e}")
            finally:
                if conn is not None and not conn.is_closed():
                    await conn.close()
            await asyncio.sleep(10)

    async def _emergency_loop(self) -> None:
        wake = asyncio.Event()
        asyncio.create_task(self._listen_for_emergency_requests(wake))
        while self.is_running:
            try:
                await self._sync_kill_switch_flag()
                async with AsyncSessionLocal() as session:
                    requests = await emergency_events.open_events(session)
                for request in requests:
                    await self._handle_emergency_request(request)
                if requests:
                    await self._sync_kill_switch_flag()
            except Exception as e:
                logger.error(f"Emergency request handling failed: {e}")
            try:
                await asyncio.wait_for(wake.wait(), timeout=5)
            except asyncio.TimeoutError:
                pass
            wake.clear()

    async def _handle_emergency_request(self, request: dict) -> None:
        request_id, action = request["id"], request["action"]

        async def save(**fields):
            async with AsyncSessionLocal() as session:
                await emergency_events.update_event(session, request_id, **fields)

        if request["status"] == "requested":
            await save(status="in_progress", acknowledged_at=utcnow())
        logger.critical(f"[EMERGENCY] Request #{request_id}: {action} (from {request['source']}).")
        try:
            if action == emergency_events.RESUME:
                self.kill_switch.reset()
                await save(status="completed", completed_at=utcnow(),
                           steps=[emergency_events.step("resumed", "ok", "New entries allowed")])
                return
            if action == emergency_events.HALT:
                steps, ok = await self.kill_switch.halt(), True
                steps.append(await self._protection_summary())
            else:
                steps, ok = await self.kill_switch.close_all(report=lambda progress: save(steps=progress))
            await save(status="completed" if ok else "failed", completed_at=utcnow(), steps=steps,
                       error=None if ok else "Some positions are still open -- close them on Binance.")
        except Exception as e:
            logger.error(f"[EMERGENCY] Request #{request_id} ({action}) failed: {e}")
            await save(status="failed", completed_at=utcnow(), error=str(e)[:500])
            await send_alert("Emergency request failed", f"{action} request #{request_id} failed: {e}")

    async def _protection_summary(self) -> dict:
        """The banner line after a halt: what's still open, and what protects it."""
        open_positions = self.position_store.all_open()
        if not open_positions:
            return emergency_events.step("positions", "ok", "No open positions")
        ids = {snap.id for snap in open_positions}
        async with AsyncSessionLocal() as session:
            resting = [o for o in await TradingRepository(session).get_open_orders() if o.position_id in ids]
        take_profits = sum(1 for o in resting if (o.leg or "") == "TP")
        stop_losses = sum(1 for o in resting if (o.leg or "") == "SL")
        text_ = f"{len(open_positions)} position(s) still open, {take_profits} take-profit(s)"
        if stop_losses:
            text_ += f" and {stop_losses} stop-loss(es)"
        return emergency_events.step("positions", "ok", text_ + " resting on Binance")

    # How often the Binance account's position mode and margin types are
    # re-checked (they only change if someone changes them on Binance).
    _ACCOUNT_CHECK_SECONDS = 600

    async def _check_account_modes(self) -> None:
        """
        The bot places orders without a positionSide (one-way mode) and its
        risk math assumes cross margin (M9 in the 2026-09-29 audit). Hedge
        mode would make every order fail, so all entries pause; isolated
        margin on a bot's coin pauses entries on that coin. Nothing is
        changed on the account -- that's the owner's call -- but the problem
        is alerted and shown on the dashboard until it's fixed.
        """
        try:
            modes = await self.broker.get_account_modes()
        except Exception as e:
            logger.warning(f"Couldn't check the Binance account's position/margin mode: {e}")
            return
        if modes is None:
            return                                          # paper mode
        hedge, margin_types = modes
        problems = []
        if hedge:
            reason = "Binance account is in hedge mode (the bot needs one-way mode)"
            self.order_manager.account_block_reason = reason
            problems.append({"key": "hedge_mode", "text": f"{reason}. New entries are paused until it's switched back."})
        else:
            self.order_manager.account_block_reason = None
        bot_symbols = {s.symbol for s in self.active_strategies}
        isolated = sorted(s for s in bot_symbols if margin_types.get(s, "").lower() == "isolated")
        self.order_manager.blocked_symbols = {s: "isolated margin on this coin (the bot needs cross margin)" for s in isolated}
        if isolated:
            problems.append({"key": "isolated_margin",
                             "text": f"Isolated margin on {', '.join(isolated)} -- the bot needs cross margin. "
                                     f"New entries on {'this coin' if len(isolated) == 1 else 'these coins'} are paused."})

        new_keys = {p["text"] for p in problems} - {p["text"] for p in self._account_problems}
        self._account_problems = problems
        for problem in problems:
            if problem["text"] in new_keys:
                logger.critical(f"[ACCOUNT] {problem['text']}")
                await send_alert("Binance account setting blocks trading", problem["text"])

    async def _poll_account_modes(self) -> None:
        while self.is_running:
            await asyncio.sleep(self._ACCOUNT_CHECK_SECONDS)
            await self._check_account_modes()

    async def _measure_binance_latency(self) -> None:
        """Times a ping to Binance every _BINANCE_LATENCY_INTERVAL_SECONDS
        for the dashboard header. Paper mode has no Binance connection."""
        rest = getattr(self.broker, "rest", None)
        if rest is None or not hasattr(rest, "ping_ms"):
            return
        while self.is_running:
            try:
                self._binance_latency_samples.append(await rest.ping_ms())
            except Exception as e:
                logger.debug(f"Binance latency ping failed: {e}")
            await asyncio.sleep(_BINANCE_LATENCY_INTERVAL_SECONDS)

    def binance_latency_ms(self) -> Optional[float]:
        """Median of the recent bot-to-Binance round trips, or None before the first."""
        if not self._binance_latency_samples:
            return None
        return round(statistics.median(self._binance_latency_samples), 1)

    async def _publish_engine_health(self) -> None:
        """Refreshes engine_health for the dashboard's Resume check."""
        while self.is_running:
            try:
                user_stream = getattr(self.broker, "user_stream", None)
                async with AsyncSessionLocal() as session:
                    await session.execute(text("""
                        INSERT INTO engine_health (id, instance_id, user_stream_connected, last_broker_reconcile_at,
                                                   account_problems, exposure, binance_latency_ms, updated_at)
                        VALUES (1, :instance, :connected, :reconciled, CAST(:problems AS JSONB),
                                CAST(:exposure AS JSONB), :latency, :now)
                        ON CONFLICT (id) DO UPDATE SET
                            instance_id = EXCLUDED.instance_id,
                            user_stream_connected = EXCLUDED.user_stream_connected,
                            last_broker_reconcile_at = EXCLUDED.last_broker_reconcile_at,
                            account_problems = EXCLUDED.account_problems,
                            exposure = EXCLUDED.exposure,
                            binance_latency_ms = EXCLUDED.binance_latency_ms,
                            updated_at = EXCLUDED.updated_at
                    """), {
                        "instance": self._singleton_instance_id,
                        "connected": user_stream.connected if user_stream is not None else None,
                        "reconciled": self.order_manager.last_broker_reconcile_at,
                        "problems": json.dumps(
                            self._account_problems + self._risk_settings_problems() + self._loop_problems()
                        ),
                        "exposure": json.dumps(await self._exposure_status()),
                        "latency": self.binance_latency_ms(),
                        "now": utcnow(),
                    })
                    await session.commit()
            except Exception as e:
                logger.debug(f"Engine health publish failed: {e}")
            await asyncio.sleep(5)

    def _loop_problems(self) -> List[dict]:
        """The dashboard's problem line while a background loop is down
        (waiting to restart -- see core/task_supervisor.py)."""
        down = self._loops.down()
        return [{"key": "loops_down", "text": f"Trading engine loops restarting: {', '.join(down)}."}] if down else []

    def _risk_settings_problems(self) -> List[dict]:
        """The dashboard's problem line while entries are refused over the
        Risk tab's settings (see _load_risk_limits)."""
        reason = self.order_manager.risk_settings_block_reason
        return [{"key": "risk_settings", "text": reason}] if reason and reason != _RISK_SETTINGS_NOT_READ else []

    async def _exposure_status(self) -> Dict:
        """The BTC-weighted exposure cap's state, for the Risk tab."""
        om = self.order_manager
        status = {"cap_pct": om.btc_exposure_cap_pct, "exposure_pct": None, **self.beta_tracker.status()}
        try:
            baseline = await om._get_daily_equity_baseline()
            if baseline > 0:
                status["exposure_pct"] = om.btc_exposure() / baseline * 100.0
        except Exception as e:
            logger.debug(f"Couldn't compute BTC-weighted exposure: {e}")
        return status

    # ------------------------------------------------------------------
    # ORDER EXECUTION / EXPOSURE CAP POLLING  (bridges the Risk tab ↔ OrderManager)
    # ------------------------------------------------------------------
    async def _poll_order_execution(self):
        """
        Reads the Risk tab's order-execution and exposure-cap settings every
        5 s into OrderManager (see its docstring for each). Starts the beta
        tracker the first time the cap is on.
        """
        om = self.order_manager
        while self.is_running:
            try:
                async with AsyncSessionLocal() as session:
                    flags = {r[0]: bool(r[1]) for r in (await session.execute(text(
                        "SELECT key, value FROM system_flags WHERE key IN "
                        "('limit_entries_enabled', 'limit_take_profit_enabled', 'btc_exposure_cap_enabled')"
                    ))).fetchall()}
                    values = {r[0]: float(r[1]) for r in (await session.execute(text(
                        "SELECT key, value FROM system_settings WHERE key IN "
                        "('limit_entry_timeout_minutes', 'btc_exposure_cap_pct')"
                    ))).fetchall()}
                limit_entries = flags.get("limit_entries_enabled", False)
                limit_tp = flags.get("limit_take_profit_enabled", False)
                timeout = values.get("limit_entry_timeout_minutes", 5.0)
                cap = values.get("btc_exposure_cap_pct", 25.0) if flags.get("btc_exposure_cap_enabled", False) else None
                if (limit_entries, timeout) != (om.limit_entries_enabled, om.limit_entry_timeout_minutes):
                    logger.info(f"[ORDER EXECUTION] Limit entries {'ON' if limit_entries else 'off'}"
                                f"{f' (cancel after {timeout:g} min)' if limit_entries else ''} via dashboard.")
                    om.limit_entries_enabled, om.limit_entry_timeout_minutes = limit_entries, timeout
                if limit_tp != om.limit_take_profit_enabled:
                    logger.info(f"[ORDER EXECUTION] Limit take-profits {'ON' if limit_tp else 'off'} via dashboard "
                                f"(applies to new positions).")
                    om.limit_take_profit_enabled = limit_tp
                if cap != om.btc_exposure_cap_pct:
                    logger.info(f"[EXPOSURE CAP] BTC-weighted cap {f'{cap:g}%' if cap is not None else 'off'} via dashboard.")
                    om.btc_exposure_cap_pct = cap
                if cap is not None and (self._beta_task is None or self._beta_task.done()):
                    self._beta_task = asyncio.create_task(self.beta_tracker.run(lambda: self.is_running))
            except Exception as e:
                logger.error(f"Order-execution settings poll failed: {e}")
            await asyncio.sleep(5)

    async def _ping_healthcheck(self):
        """Every minute: healthy while candles arrive and broker
        reconciliation succeeds; otherwise a failure with the reason."""
        while self.is_running:
            try:
                now = time.monotonic()
                reconciled = self.order_manager.last_broker_reconcile_at
                problem = engine_problem(
                    uptime=now - self._started_monotonic,
                    candle_age=now - self._last_candle_at if self._last_candle_at is not None else None,
                    reconcile_age=(utcnow() - reconciled).total_seconds() if reconciled is not None else None,
                    entries_paused=self.order_manager.entries_paused_reason or self.order_manager.risk_settings_block_reason,
                    account_block=self.order_manager.account_block_reason,
                    loops_down=", ".join(self._loops.down()) or None,
                )
                await self._healthcheck.ping(ok=problem is None, reason=problem)
            except Exception as e:
                logger.debug(f"Healthcheck ping failed: {e}")
            await asyncio.sleep(PING_EVERY_SECONDS)

    async def _periodic_limit_entry_expiry(self):
        """Every 15 s, cancels limit entries past their timeout -- runs even
        with limit entries off, so ones placed before switching off still go."""
        while self.is_running:
            await asyncio.sleep(15)
            try:
                await self.order_manager.cancel_expired_limit_entries()
            except Exception as e:
                logger.error(f"Limit-entry expiry sweep failed: {e}")

    # ------------------------------------------------------------------
    # ALLOW SHORT POSITIONS POLLING  (bridges dashboard Risk-tab toggle ↔ engine)
    # ------------------------------------------------------------------
    async def _poll_allow_short_positions(self):
        """Reads system_flags every 5 s so the Risk tab's short-positions toggle takes effect live."""
        while self.is_running:
            try:
                async with AsyncSessionLocal() as session:
                    result = await session.execute(
                        text("SELECT value FROM system_flags WHERE key = 'allow_short_positions'")
                    )
                    row = result.fetchone()
                    if row is not None:
                        new_val = bool(row[0])
                        if new_val != self.allow_short_positions:
                            logger.info(
                                f"[SHORT POSITIONS] {'Enabled' if new_val else 'Disabled'} via dashboard."
                            )
                            self.allow_short_positions = new_val
            except Exception as e:
                logger.error(f"Allow-short-positions poll failed: {e}")
            await asyncio.sleep(5)

    async def _poll_dynamic_sizing(self):
        """Reads system_flags every 5 s so the Risk tab's dynamic-sizing toggle takes effect live."""
        while self.is_running:
            try:
                async with AsyncSessionLocal() as session:
                    result = await session.execute(
                        text("SELECT value FROM system_flags WHERE key = 'dynamic_sizing_enabled'")
                    )
                    row = result.fetchone()
                    if row is not None:
                        new_val = bool(row[0])
                        if new_val != self.dynamic_sizing_enabled:
                            logger.info(
                                f"[DYNAMIC SIZING] {'Enabled' if new_val else 'Disabled'} via dashboard."
                            )
                            self.dynamic_sizing_enabled = new_val
            except Exception as e:
                logger.error(f"Dynamic-sizing poll failed: {e}")
            await asyncio.sleep(5)

    # ------------------------------------------------------------------
    # MIN SIGNAL CONFIDENCE POLLING  (bridges dashboard Risk-tab slider ↔ engine)
    # ------------------------------------------------------------------
    async def _poll_min_signal_confidence(self):
        """Reads system_settings every 5 s so the Risk tab's slider takes effect live."""
        while self.is_running:
            try:
                async with AsyncSessionLocal() as session:
                    result = await session.execute(
                        text("SELECT value FROM system_settings WHERE key = 'min_signal_confidence'")
                    )
                    row = result.fetchone()
                    if row is not None and float(row[0]) != self.min_signal_confidence:
                        logger.info(
                            f"[SIGNAL CONFIDENCE] Threshold changed via dashboard: "
                            f"{self.min_signal_confidence:.0%} -> {float(row[0]):.0%}"
                        )
                        self.min_signal_confidence = float(row[0])
            except Exception as e:
                logger.error(f"Min signal confidence poll failed: {e}")
            await asyncio.sleep(5)

    # ------------------------------------------------------------------
    # RISK LIMITS POLLING  (bridges dashboard Risk-tab position/margin controls ↔ engine)
    # ------------------------------------------------------------------
    async def _load_reserved_margin(self) -> None:
        """Applies the Risk tab's reserved margin switches (risk/reserved_margin.py)
        to the entry check. A failed read keeps the last share."""
        try:
            async with AsyncSessionLocal() as session:
                reserves = await reserved_margin.read(session)
        except Exception as e:
            logger.error(f"Reserved margin read failed (keeping the last): {e}")
            return
        limits = self.risk_manager.limits
        share = reserves.active_share
        if abs(share - limits.reserve_share) > 1e-9:
            old_cap = limits.active_trade_cap()
            limits.reserve_share = share
            logger.info(
                f"[RISK LIMITS] Reserved margin: {share:.0%} of capacity in use -> up to {limits.active_trade_cap()} "
                f"trades (was {old_cap}), {limits.active_margin_pct():.2%} margin"
            )

    async def _poll_risk_limits(self):
        """Re-reads the Risk tab's limits every 5 s (see _load_risk_limits)."""
        while self.is_running:
            await asyncio.sleep(5)
            await self._load_risk_limits()

    async def _load_risk_limits(self) -> None:
        """
        Applies the Risk tab's "Max Concurrent Trades", "Max Margin
        Utilization" and "Daily loss limit" to the live RiskEngine (the same
        object OrderManager.submit_entry checks every signal against), so a
        change takes effect on the next signal.

        Fails closed: until all three have been read and are in range, entries
        are refused (OrderManager.risk_settings_block_reason) instead of
        checked against the .env defaults, which allow more than the dashboard
        does. A failed read keeps the last good values.

        Also reads the drawdown-from-peak limit's state (risk/peak_drawdown.py)
        that OrderManager refuses entries on.
        """
        try:
            async with AsyncSessionLocal() as session:
                peak_state = await peak_drawdown.read_state(session)
            self.order_manager.equity_peak = peak_state["peak"]
            self.order_manager.peak_drawdown_breached = peak_state["breached"]
            if peak_state["limit"] != self.order_manager.peak_drawdown_limit:
                logger.info(f"[RISK LIMITS] Drawdown from peak: {self.order_manager.peak_drawdown_limit:.0%} -> "
                            f"{peak_state['limit']:.0%}")
                self.order_manager.peak_drawdown_limit = peak_state["limit"]
        except Exception as e:
            logger.error(f"Drawdown-from-peak state read failed (keeping the last): {e}")

        try:
            async with AsyncSessionLocal() as session:
                rows = {r[0]: r[1] for r in (await session.execute(text(
                    "SELECT key, value FROM system_settings WHERE key IN ("
                    + ", ".join(f"'{key}'" for key in RISK_SETTING_BOUNDS) + ")"
                ))).fetchall()}
        except Exception as e:
            logger.error(f"Risk limits poll failed (keeping the last values): {e}")
            return

        om = self.order_manager
        problem = risk_settings_problem(rows)
        if problem:
            if problem != om.risk_settings_block_reason:
                logger.critical(f"[RISK LIMITS] {problem}")
                await send_alert("Risk settings missing or out of range -- entries blocked", problem)
            om.risk_settings_block_reason = problem
            return

        limits = self.risk_manager.limits
        for attribute, label, new_val in (
            ("max_concurrent_positions", "Max concurrent trades", int(rows["max_concurrent_positions"])),
            ("max_aggregate_notional_pct", "Max margin utilization", float(rows["max_aggregate_notional_pct"])),
            ("max_drawdown", "Daily loss limit", float(rows["max_daily_drawdown_pct"])),
        ):
            if new_val != getattr(limits, attribute):
                logger.info(f"[RISK LIMITS] {label}: {getattr(limits, attribute):g} -> {new_val:g}")
                setattr(limits, attribute, new_val)
        await self._load_reserved_margin()
        if om.risk_settings_block_reason:
            if om.risk_settings_block_reason != _RISK_SETTINGS_NOT_READ:
                logger.warning("[RISK LIMITS] Risk settings are valid again -- entries allowed.")
                await send_alert("Risk settings fixed -- entries allowed", "The Risk tab's limits are set and in range again.")
            om.risk_settings_block_reason = None

    # ------------------------------------------------------------------
    # BOT COMMAND POLLING  (bridges API bot actions ↔ engine strategies)
    # ------------------------------------------------------------------
    async def _poll_bot_commands(self):
        """
        Reads the bot_status table every 10 s and updates the is_paused flag
        on each strategy instance so that UI Start / Pause / Stop actions
        actually affect live signal generation in this process.
        """
        while self.is_running:
            try:
                await self._apply_bot_statuses()
            except Exception as e:
                logger.error(f"Bot command poll failed: {e}")
            await asyncio.sleep(10)

    async def _apply_bot_statuses(self) -> None:
        """Sets each loaded strategy's is_paused from its bot_status row. A
        bot with no row stays as it is -- paused from the moment it's built."""
        async with AsyncSessionLocal() as session:
            rows = (await session.execute(text("SELECT bot_id, status FROM bot_status"))).mappings().fetchall()
        for row in rows:
            strategy = self._bot_map.get(row["bot_id"])
            if strategy is None:
                continue
            paused = row["status"].lower() in ("paused", "stopped")
            if paused != strategy.is_paused:
                logger.info(
                    f"[BOT {row['bot_id']}] {strategy.strategy_id} ({strategy.symbol}) → "
                    f"{'PAUSED' if paused else 'RUNNING'} per its status."
                )
            strategy.is_paused = paused

    # ------------------------------------------------------------------
    # BOT ROSTER RELOAD  (bots created / deleted / edited from the dashboard)
    # ------------------------------------------------------------------
    async def _poll_bot_roster(self):
        """
        Re-reads the `bots` table every _BOT_ROSTER_POLL_SECONDS. Before
        this, the roster was read only at startup, so recreating bots from
        the dashboard left the engine evaluating the deleted ones while
        every new bot showed "Running" and never produced a signal
        (confirmed live: 100 bots silent for 2h+ after a reset).
        """
        while self.is_running:
            await asyncio.sleep(_BOT_ROSTER_POLL_SECONDS)
            try:
                await self._reload_bot_roster()
            except Exception as e:
                logger.error(f"Bot roster reload failed: {e}")
            await self._publish_roster()

    async def _publish_roster(self) -> None:
        """
        Mirrors the loaded roster into engine_bots for the Anomaly Scanner
        (monitoring/anomaly_checks.py check_engine_roster). Rewritten whole
        every poll so reported_at doubles as proof this loop is alive.
        """
        now = utcnow()
        rows = [
            {"bot_id": s.bot_id, "symbol": s.symbol, "strategy_id": s.strategy_id,
             "instance_id": self._singleton_instance_id, "loaded_at": getattr(s, "loaded_at", None) or now,
             "warmed": bool(getattr(s, "warmed", False)) or not getattr(s, "needs_warmup", True),
             "reported_at": now}
            for s in self.active_strategies
        ]
        try:
            async with AsyncSessionLocal() as session:
                await session.execute(text("DELETE FROM engine_bots"))
                if rows:
                    await session.execute(text("""
                        INSERT INTO engine_bots (bot_id, symbol, strategy_id, instance_id, loaded_at, warmed, reported_at)
                        VALUES (:bot_id, :symbol, :strategy_id, :instance_id, :loaded_at, :warmed, :reported_at)
                    """), rows)
                await session.commit()
        except Exception as e:
            logger.error(f"Publishing the engine roster failed: {e}")

    async def _reload_bot_roster(self) -> None:
        loaded = {s.bot_id: getattr(s, "roster_signature", None) for s in self.active_strategies}
        to_load, to_drop = plan_roster_changes(loaded, await fetch_bot_rows())
        if not to_load and not to_drop:
            return

        added = [s for s in (build_strategy(row) for row in to_load) if s is not None]
        async with AsyncSessionLocal() as session:
            statuses = {
                r[0]: str(r[1]).lower()
                for r in (await session.execute(text("SELECT bot_id, status FROM bot_status"))).fetchall()
            }
        for strategy in added:
            strategy.position_store = self.position_store
            if hasattr(strategy, "refresh_config"):
                try:
                    await _load_strategy_config(strategy)
                except Exception as e:
                    logger.error(f"Config load failed for new bot {strategy.bot_id}: {e}")
        # A bot with no bot_status row yet is treated as paused until
        # _poll_bot_commands sees one -- never trade on a missing status.
        for strategy in added:
            strategy.is_paused = statuses.get(strategy.bot_id, "paused") in ("paused", "stopped")
        await self._warm_up(added)

        dropped = set(to_drop)
        roster = [s for s in self.active_strategies if s.bot_id not in dropped] + added
        roster.sort(key=lambda s: s.bot_id)
        # Swap in a new list rather than mutating the old one -- a candle
        # being evaluated right now keeps iterating the list it started with.
        self.active_strategies = roster
        self.feature_engine.strategies = roster
        self._bot_map = {s.bot_id: s for s in roster}
        self.symbols = sorted({s.symbol for s in roster}) + [
            s for s in self._watchlist_only_symbols if s not in {r.symbol for r in roster}
        ]

        logger.info(
            f"[ROSTER] Reloaded bots: +{len(added)} / -{len(dropped)} -> "
            f"{len(roster)} bots on {len({s.symbol for s in roster})} symbols."
        )
        await self._sync_ws_subscription()

    async def _warm_up(self, strategies: List[BaseStrategy]) -> None:
        """
        Replays recent closed 1m candles from Binance into each strategy
        (signals discarded) so its indicators are ready now rather than
        after its full lookback of live candles -- Goal Hunter otherwise
        sits silent for 51 minutes after every start or bot change.
        """
        by_symbol: Dict[str, List[BaseStrategy]] = {}
        for strategy in strategies:
            if getattr(strategy, "needs_warmup", True):
                by_symbol.setdefault(strategy.symbol, []).append(strategy)
        if not by_symbol:
            return

        semaphore = asyncio.Semaphore(_WARMUP_CONCURRENCY)
        warmed = 0

        async def warm(symbol: str, group: List[BaseStrategy]) -> None:
            nonlocal warmed
            async with semaphore:
                candles = await fetch_closed_klines(symbol, "1m", _WARMUP_CANDLES)
            if not candles:
                return
            for strategy in group:
                try:
                    await strategy.warm_up(candles)
                    strategy.last_candle_ts = candles[-1].timestamp
                    strategy.warmed = True
                    warmed += 1
                except Exception as e:
                    logger.error(f"Warm-up failed for bot {strategy.bot_id} ({symbol}): {e}")

        await asyncio.gather(*(warm(sym, grp) for sym, grp in by_symbol.items()))
        logger.info(f"[WARM-UP] {warmed}/{sum(len(g) for g in by_symbol.values())} strategies warmed from recent 1m candles.")

    def _strategies_to_backfill(self) -> Dict[str, List[BaseStrategy]]:
        by_symbol: Dict[str, List[BaseStrategy]] = {}
        for strategy in self.active_strategies:
            if getattr(strategy, "needs_warmup", True) and getattr(strategy, "last_candle_ts", None) is not None:
                by_symbol.setdefault(strategy.symbol, []).append(strategy)
        return by_symbol

    async def _on_market_data_reconnected(self) -> None:
        """
        The market-data socket's reconnect hook (BinanceWebSocketAdapter.
        on_reconnected), awaited before the socket is read -- so it only
        starts the fill-in and returns. Filling in used to run right here and
        took ~100 s for 100 coins; the unread socket missed Binance's pings
        and was dropped, and every reconnect started another fill-in: on
        2-3 Oct 2026 that looped every ~2 minutes for 11 hours, every price
        arriving ~100 s late and dropped as stale, no candles and no signals.
        Live candles for a coin still being filled in are held and fed after
        its missed ones (_release_held_candles).
        """
        by_symbol = self._strategies_to_backfill()
        for symbol in by_symbol:
            self._held_candles.setdefault(symbol, [])
        task = asyncio.create_task(self._backfill_missed_candles(by_symbol))
        self._backfill_tasks.add(task)
        task.add_done_callback(self._backfill_tasks.discard)

    async def _release_held_candles(self, symbol: str) -> None:
        """Feeds a coin's live candles held during its fill-in, oldest first,
        as live candles: their signals go through the stale check like any
        other. Candles the fill-in already covered are skipped by the
        feature engine's last_candle_ts check."""
        while True:
            held = self._held_candles.get(symbol)
            if not held:
                # No await between the check and the pop: a candle arriving
                # now goes straight to the strategies, after everything held.
                self._held_candles.pop(symbol, None)
                return
            batch = list(held)
            held.clear()
            for candle in batch:
                try:
                    for signal in await self.feature_engine.process_candle(candle):
                        self._enqueue_signal(signal, candle.timestamp)
                except Exception as e:
                    logger.error(f"Processing a held candle for {symbol} failed: {e}")

    async def _backfill_missed_candles(self, by_symbol: Optional[Dict[str, List[BaseStrategy]]] = None) -> None:
        """
        Candles that closed while the market-data socket was down are never
        delivered, so every strategy's indicators would silently run on
        history with a gap (#19 in SAFETY_AUDIT_2026-10-02_REVISED.md).
        Started by _on_market_data_reconnected, alongside the socket. Each
        strategy is fed the closed 1m candles newer than its last one, the
        way _warm_up does -- signals from them are discarded, they're old.
        Only the minutes actually missed are fetched (a short reconnect is
        a couple of candles, not _WARMUP_CANDLES); a gap longer than
        _WARMUP_CANDLES minutes is refilled from the newest _WARMUP_CANDLES,
        more than any strategy's lookback.
        """
        if by_symbol is None:
            by_symbol = self._strategies_to_backfill()
        if not by_symbol:
            return

        semaphore = asyncio.Semaphore(_BACKFILL_CONCURRENCY)
        filled: Dict[str, int] = {}
        unavailable: List[str] = []

        async def fill(symbol: str, group: List[BaseStrategy], client: httpx.AsyncClient) -> None:
            lock = self._backfill_locks.setdefault(symbol, asyncio.Lock())
            try:
                async with lock:
                    oldest = min(s.last_candle_ts for s in group)
                    gap_minutes = int((utcnow() - oldest).total_seconds() // 60) + 2
                    try:
                        async with semaphore:
                            candles = await fetch_closed_klines(symbol, "1m", max(2, min(_WARMUP_CANDLES, gap_minutes)),
                                                                client=client)
                    except Exception as e:
                        logger.error(f"Fetching missed candles for {symbol} failed: {e}")
                        candles = []
                    if not candles:
                        unavailable.append(symbol)
                        return
                    for strategy in group:
                        missed = [c for c in candles if c.timestamp > strategy.last_candle_ts]
                        if not missed:
                            continue
                        try:
                            await strategy.warm_up(missed)
                            strategy.last_candle_ts = missed[-1].timestamp
                            filled[symbol] = len(missed)
                        except Exception as e:
                            logger.error(f"Filling in missed candles failed for bot {strategy.bot_id} ({symbol}): {e}")
            finally:
                await self._release_held_candles(symbol)

        started = time.monotonic()
        async with httpx.AsyncClient(timeout=settings.HTTP_TIMEOUT_SECONDS) as client:
            await asyncio.gather(*(fill(symbol, group, client) for symbol, group in by_symbol.items()))
        logger.info(f"[BACKFILL] Done in {time.monotonic() - started:.1f}s for {len(by_symbol)} coin(s).")
        if filled:
            logger.warning(f"[BACKFILL] Filled in {sum(filled.values())} missed candle(s) on {len(filled)} coin(s) "
                           f"after the market-data reconnect.")
        if unavailable:
            logger.warning(f"[BACKFILL] Couldn't fetch missed candles for {', '.join(sorted(unavailable))} -- "
                           f"their indicators may skip the reconnect's minutes.")

    # ------------------------------------------------------------------
    # MANUAL CLOSE POLLING  (bridges the "Market/Limit Close Position" buttons)
    # ------------------------------------------------------------------
    async def _poll_manual_close_requests(self):
        """
        Reads positions.close_requested (+ close_limit_price) every 5 s.
        The API process doesn't hold the live broker connection or
        position store — only this worker process does — so a
        dashboard-initiated close is flagged in the DB and picked up here,
        same bridging pattern as _poll_bot_commands.

        close_requested stays True until the position actually closes, so
        this re-polls (and re-calls close_position) every cycle for as
        long as a resting LIMIT close order takes to fill — could be
        hours. close_position/_flatten_position are idempotent no-ops once
        an order for this leg already exists, so repeating the call is
        harmless, but logging CRITICAL on every single cycle isn't: it
        used to spam the terminal and (once the dashboard notification
        center started forwarding CRITICAL) the notification bell every
        5 seconds for the entire time an order sat resting. The one
        CRITICAL log worth surfacing is _flatten_position's own [FLATTEN]
        line, which only fires when an order is actually newly placed.
        """
        while self.is_running:
            try:
                async with AsyncSessionLocal() as session:
                    repo = TradingRepository(session)
                    requests = await repo.list_close_requested_positions()
                for position_id, limit_price in requests:
                    kind = f"LIMIT @ {limit_price}" if limit_price is not None else "MARKET"
                    logger.debug(f"[MANUAL CLOSE] Requested via dashboard for position id={position_id} ({kind})")
                    await self.order_manager.close_position(position_id, reason=ExitReason.MANUAL, limit_price=limit_price)
                await self._process_untracked_close_requests()
            except Exception as e:
                logger.error(f"Manual close poll failed: {e}")
            await asyncio.sleep(5)

    async def _poll_take_profit_update_requests(self):
        """
        Reads positions.pending_take_profit_price every 5 s -- the bridge
        for the dashboard's "Edit Take Profit" action, same pattern as
        _poll_manual_close_requests. Unlike a close request, a TP replace
        is one decisive cancel-then-place action rather than a resting
        order that can legitimately take hours to fill, so
        OrderManager.update_take_profit clears the flag itself once it has
        acted on the request -- this loop never needs to re-drive the same
        request across multiple cycles the way manual-close polling does.
        """
        while self.is_running:
            try:
                async with AsyncSessionLocal() as session:
                    repo = TradingRepository(session)
                    requests = await repo.list_take_profit_update_requests()
                for position_id, new_price in requests:
                    logger.info(f"[TP UPDATE] Requested via dashboard for position id={position_id} -> {new_price}")
                    await self.order_manager.update_take_profit(position_id, new_price)
            except Exception as e:
                logger.error(f"Take-profit update poll failed: {e}")
            await asyncio.sleep(5)

    async def _poll_stop_loss_update_requests(self):
        """
        Reads positions.pending_stop_loss_price every 5 s -- the bridge
        for the dashboard's "Edit Stop Loss" action. Same shape as
        _poll_take_profit_update_requests (see its docstring): a SL
        replace is one decisive cancel-then-place action, so
        OrderManager.update_stop_loss clears the flag itself once acted
        on, and this loop never needs to re-drive the same request.
        """
        while self.is_running:
            try:
                async with AsyncSessionLocal() as session:
                    repo = TradingRepository(session)
                    requests = await repo.list_stop_loss_update_requests()
                for position_id, new_price in requests:
                    logger.info(f"[SL UPDATE] Requested via dashboard for position id={position_id} -> {new_price}")
                    await self.order_manager.update_stop_loss(position_id, new_price)
            except Exception as e:
                logger.error(f"Stop-loss update poll failed: {e}")
            await asyncio.sleep(5)

    async def _poll_position_timeouts(self):
        """
        Force-closes a position at market once it's been open longer than
        its bot's configured max_hold_minutes, regardless of whether its
        SL/TP has triggered yet. Nothing enforced a time limit before this
        -- a position sat open indefinitely as long as price never reached
        either bracket, which doesn't fit a bot tuned for quick, frequent
        trades with tight profit targets (a slow chop can sit inside a
        1-2% band for hours). bot_configs.max_hold_minutes is NULL by
        default (no deadline, the old unbounded behavior) -- only bots
        that opt in are affected.
        """
        while self.is_running:
            await asyncio.sleep(60)
            try:
                async with AsyncSessionLocal() as session:
                    repo = TradingRepository(session)
                    open_positions = await repo.list_open_positions()

                now = utcnow()
                for position in open_positions:
                    async with AsyncSessionLocal() as session:
                        repo = TradingRepository(session)
                        config = await repo.get_bot_config(position.bot_id)
                    max_hold = config.get("max_hold_minutes")
                    if not max_hold:
                        continue

                    age_minutes = (now - position.opened_at).total_seconds() / 60.0
                    if age_minutes < max_hold:
                        continue

                    logger.critical(
                        f"[TIMEOUT CLOSE] pos={position.id} {position.symbol} bot={position.bot_id} "
                        f"open {age_minutes:.1f}min >= {max_hold}min limit — closing at market."
                    )
                    await self.order_manager.close_position(position.id, reason=ExitReason.TIMEOUT)
            except Exception as e:
                logger.error(f"Position timeout poll failed: {e}")

    async def _poll_trailing_stops(self):
        """
        Every 15s, ratchets each open position's stop-loss tighter once
        price has moved favorably enough to arm it -- see
        _compute_trailing_stop_update for the actual math. Opt-in per bot
        (bot_configs.trailing_stop_enabled, off by default -- see
        apps/api/api_server.py's Bot Settings endpoints) and a no-op for
        any bot with stop_loss_enabled=False (nothing to ratchet) or a
        position whose SL bracket hasn't been placed/confirmed yet
        (stop_loss_price still None in PositionStore).

        Reuses OrderManager.update_stop_loss -- the exact same place-
        then-cancel replace path the dashboard's "Edit Stop Loss" action
        already uses -- so this gets its safety (a failed replacement
        never leaves the position unprotected mid-swap) for free instead
        of needing a new mechanism. Calling it with an unchanged price is
        already a cheap no-op (see _update_exit_bracket), so recomputing
        the target fresh every cycle and letting it decide whether
        anything actually needs to move is safe and simple -- no separate
        "already requested this price" bookkeeping needed here.
        """
        while self.is_running:
            await asyncio.sleep(15)
            try:
                for snap in self.position_store.all_open():
                    if snap.stop_loss_price is None:
                        continue
                    current_price = self.mark_prices.get(snap.symbol)
                    if current_price is None:
                        continue

                    async with AsyncSessionLocal() as session:
                        repo = TradingRepository(session)
                        config = await repo.get_bot_config(snap.bot_id)
                    if not config.get("trailing_stop_enabled") or not config.get("stop_loss_enabled", True):
                        continue

                    new_sl = _compute_trailing_stop_update(
                        is_long=(snap.side == "LONG"),
                        entry_price=snap.avg_entry_price,
                        current_price=current_price,
                        current_stop_loss_price=snap.stop_loss_price,
                        activation_pct=float(config.get("trailing_stop_activation_pct") or 1.0),
                        distance_pct=float(config.get("trailing_stop_distance_pct") or 0.5),
                    )
                    if new_sl is None:
                        continue

                    logger.info(
                        f"[TRAILING STOP] pos={snap.id} {snap.symbol} tightening SL "
                        f"{snap.stop_loss_price:.6f} -> {new_sl:.6f} (price={current_price})"
                    )
                    await self.order_manager.update_stop_loss(snap.id, new_sl)
            except Exception as e:
                logger.error(f"Trailing-stop poll failed: {e}")

    # ------------------------------------------------------------------
    # RECONCILIATION  (resolves orders left ambiguous by a timeout/crash)
    # ------------------------------------------------------------------
    async def _periodic_reconciliation(self):
        while self.is_running:
            await asyncio.sleep(settings.RECONCILE_INTERVAL_SECONDS)
            try:
                await self.order_manager.resolve_stale_orders()
            except Exception as e:
                logger.error(f"Periodic reconciliation failed: {e}")

    async def _periodic_naked_position_guard(self):
        """
        Every 60s, checks every position this process believes is open
        still has a live SL AND TP order on file and re-arms whichever leg
        is missing -- see OrderManager.guard_naked_positions's docstring.
        This is the second half of the D11 fix in ORDER_LIFECYCLE_AUDIT.md:
        the first half (retry-with-widening in
        OrderManager._place_exit_brackets) only covers a leg failing at
        initial placement time; this sweep additionally catches a leg that
        was live and later ended up dead for any other reason. Confirmed
        live: without either fix, 3 of 9 open positions ran with no
        stop-loss for hours because a failed placement was never retried
        and nothing else ever checked back.
        """
        while self.is_running:
            await asyncio.sleep(60)
            try:
                await self.order_manager.guard_naked_positions()
            except Exception as e:
                logger.error(f"Naked-position guard sweep failed: {e}")

    async def _resync_with_broker(self, reason: str) -> None:
        """
        Called by the fill stream when events may have been missed (it
        reconnected -- Binance doesn't replay what a dropped connection
        missed -- or a fill couldn't be applied): reconciles orders with
        Binance now instead of at the next 15-30 s sweep. One at a time; a
        request while one runs is covered by it.
        """
        if self._resync_running:
            return
        self._resync_running = True
        logger.warning(f"[RESYNC] {reason} -- reconciling orders with Binance now.")
        try:
            await self.order_manager.reconcile_broker_state()
            await self.order_manager.resolve_stale_orders()
        except Exception as e:
            logger.error(f"Reconciling after '{reason}' failed: {e}")
        finally:
            self._resync_running = False

    async def _periodic_broker_reconciliation(self):
        """
        Bidirectional broker-vs-DB order sweep -- see
        OrderManager.reconcile_broker_state's docstring. Distinct from
        _periodic_reconciliation (which only ever re-checks orders the DB
        already knows about, on that per-order loop's own age-gated
        cadence): this asks the broker directly what it actually has open,
        closing the gap that let a real fill sit stale in the DB for
        minutes (see _poll_position_reconciliation's grace period) and
        surfacing conditional orders resting on the broker with no DB row
        at all -- confirmed live, both previously invisible until now.
        """
        # Sweep first, then wait: waiting first left the Resume check
        # ("orders reconciled in the last 2 minutes") failing for a while
        # after every engine start.
        while self.is_running:
            try:
                await self.order_manager.reconcile_broker_state()
            except Exception as e:
                logger.error(f"Broker-state reconciliation failed: {e}")
            await asyncio.sleep(settings.BROKER_RECONCILE_INTERVAL_SECONDS)

    async def _poll_funding_fees(self):
        """
        Every 30 minutes, pulls any new funding-fee settlements (charged
        or paid every 8h on any open perpetual position) from the broker
        and persists them -- see database/models/funding_fee.py's
        docstring for why this mattered: get_current_equity's local
        ledger had no way to see this real, recurring cash flow at all,
        which was part of why it structurally drifted from the account's
        real equity over time. A no-op in paper mode (BrokerClient's
        default get_funding_fee_history returns [] with no network call).

        Resumes from the latest already-recorded event's own timestamp
        (inclusive) rather than tracking a separate watermark -- a
        restart re-fetches at most the last poll's window, and
        record_funding_fee_events' ON CONFLICT DO NOTHING makes
        re-fetching that overlap harmless rather than a double-count.
        """
        while self.is_running:
            await asyncio.sleep(30 * 60)
            try:
                async with AsyncSessionLocal() as session:
                    repo = TradingRepository(session)
                    since = await repo.get_funding_poll_start()
                    start_time_ms = to_epoch_ms(since) if since else None
                    events = await self.broker.get_funding_fee_history(start_time_ms=start_time_ms)
                    inserted = await repo.record_funding_fee_events(events)
                if inserted:
                    logger.info(f"[FUNDING] Recorded {inserted} new funding-fee event(s).")
            except Exception as e:
                logger.error(f"Funding-fee poll failed: {e}")

    async def _poll_position_reconciliation(self):
        """
        Compares our own position ledger (position_store) against the
        broker's real reported position for every symbol we think we're
        exposed to. This is the earliest possible signal of ledger drift —
        the exact class of bug (duplicate engine instances, a missed WS
        fill) that silently corrupted the SOL ledger for ~40 minutes before
        it was caught by hand, entirely through manual inspection.

        A mismatch must persist across
        settings.POSITION_MISMATCH_ALERT_AFTER_CHECKS consecutive checks
        (see _update_mismatch_streaks) before it's escalated to CRITICAL +
        an alert -- confirmed live: a real fill's execution report can lag
        the broker's own state by several minutes under real concurrent
        multi-bot load, and the separate order-level reconciliation loop
        (not this one) is what actually catches up and resolves it.
        Screaming "needs manual review" on the very first check for
        something that reliably self-heals within a few minutes was alert
        fatigue on a false positive, not a useful signal. Below the
        threshold this still logs at WARNING (with a visible grace
        counter) so there's a trail without paging anyone.
        """
        while self.is_running:
            await asyncio.sleep(60)
            try:
                broker_positions = await self.broker.get_positions()
                broker_qty_by_symbol = {}
                for p in broker_positions:
                    qty = float(p.get("positionAmt", p.get("size", 0)) or 0)
                    if qty != 0:
                        broker_qty_by_symbol[p["symbol"]] = qty

                try:
                    await self._check_untracked_positions(broker_positions)
                except Exception as e:
                    logger.error(f"Untracked-position check failed: {e}")

                mismatches = _compute_position_mismatches(self.position_store.all_open(), broker_qty_by_symbol)
                self._position_mismatch_streaks = _update_mismatch_streaks(
                    set(mismatches.keys()), self._position_mismatch_streaks
                )

                async with AsyncSessionLocal() as session:
                    await session.execute(text("""
                        INSERT INTO system_flags (key, value)
                        VALUES ('position_mismatch_detected', :active)
                        ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value
                    """), {"active": bool(mismatches)})
                    await session.commit()

                for pos_id, (snap, ours, real) in mismatches.items():
                    streak = self._position_mismatch_streaks[pos_id]
                    message = (
                        f"pos={snap.id} {snap.symbol} bot={snap.bot_id}: our ledger says "
                        f"{ours}, broker reports {real}."
                    )
                    if streak < settings.POSITION_MISMATCH_ALERT_AFTER_CHECKS:
                        logger.warning(
                            f"[LEDGER MISMATCH] (grace {streak}/{settings.POSITION_MISMATCH_ALERT_AFTER_CHECKS}) {message}"
                        )
                    else:
                        # Broker flat, ledger open: an exit fill we never
                        # applied. Book it from the broker's own trade
                        # history if the fills account for the position;
                        # anything else still needs a human.
                        if not real:
                            try:
                                if await self.order_manager.recover_closed_position(snap):
                                    continue
                            except Exception as e:
                                logger.error(f"Recovering pos={snap.id} {snap.symbol} from broker fills failed: {e}")
                        logger.critical(f"[LEDGER MISMATCH] {message} Needs manual review.")
                        await send_alert("Position Ledger Mismatch Detected", message)
            except Exception as e:
                logger.error(f"Position reconciliation check failed: {e}")

    # ------------------------------------------------------------------
    # CUSTOM WATCHLIST POLLING  (dashboard-added ticker symbols)
    # ------------------------------------------------------------------
    # A Binance position with no ledger entry must be seen on this many
    # position checks in a row (60 s apart) before it's reported: a fill whose
    # confirmation is still on its way looks the same for a moment.
    _UNTRACKED_CONFIRM_CHECKS = 2

    async def _check_untracked_positions(self, broker_positions: list) -> None:
        """
        Finds positions Binance holds on coins where the ledger has none --
        the gap the per-position mismatch check can't see, since it only
        walks positions the ledger already knows (H4 in the 2026-09-29
        audit). A missed or duplicate fill, a manual trade or what's left of
        a partial liquidation would otherwise sit with no take-profit, no
        place in the risk limits, and outside every close.

        Alert-only by design: the position is recorded in
        untracked_positions, counted toward the portfolio limits
        (PositionStore.external_positions), and entries on that coin are
        blocked -- nothing is closed unless you ask (or close-all runs).
        """
        tracked = {snap.symbol for snap in self.position_store.all_open()}
        in_flight = self.position_store.pending_symbols()
        seen: Dict[str, Tuple[float, Optional[float]]] = {}
        for p in broker_positions:
            qty = float(p.get("positionAmt", p.get("size", 0)) or 0)
            symbol = p.get("symbol")
            if qty and symbol not in tracked and symbol not in in_flight:
                entry = p.get("entryPrice", p.get("avg_entry_price"))
                seen[symbol] = (qty, float(entry) if entry not in (None, "") and float(entry) > 0 else None)

        self._untracked_streaks = {s: self._untracked_streaks.get(s, 0) + 1 for s in seen}
        async with AsyncSessionLocal() as session:
            known = {r[0] for r in (await session.execute(text("SELECT symbol FROM untracked_positions"))).fetchall()}
            # Already-recorded rows stay confirmed (e.g. after an engine restart).
            confirmed = {
                s: v for s, v in seen.items()
                if s in known or self._untracked_streaks[s] >= self._UNTRACKED_CONFIRM_CHECKS
            }
            now = utcnow()
            for symbol, (qty, entry) in confirmed.items():
                await session.execute(text("""
                    INSERT INTO untracked_positions (symbol, quantity, entry_price, first_seen_at, last_seen_at, close_requested)
                    VALUES (:symbol, :qty, :entry, :now, :now, FALSE)
                    ON CONFLICT (symbol) DO UPDATE SET
                        quantity = EXCLUDED.quantity, entry_price = EXCLUDED.entry_price, last_seen_at = EXCLUDED.last_seen_at
                """), {"symbol": symbol, "qty": qty, "entry": entry, "now": now})
            gone = sorted(known - set(confirmed))
            if gone:
                await session.execute(text("DELETE FROM untracked_positions WHERE symbol = ANY(:gone)"), {"gone": gone})
            await session.commit()

        self.position_store.external_positions = confirmed
        for symbol in sorted(set(confirmed) - known):
            qty, entry = confirmed[symbol]
            side = "long" if qty > 0 else "short"
            at = f" (entry {entry:g})" if entry else ""
            message = (
                f"Binance holds a {side} {abs(qty):g} {symbol} position{at} that the bot has no record of. "
                f"It counts toward your position limits and the bot won't open new entries on {symbol} "
                f"until it's gone. Close it from the dashboard or on Binance."
            )
            logger.critical(f"[UNTRACKED POSITION] {message}")
            await send_alert(f"Untracked position on Binance: {symbol}", message)
        for symbol in gone:
            logger.warning(f"[UNTRACKED POSITION] {symbol} is no longer untracked.")
            await send_alert(f"Untracked position resolved: {symbol}",
                             f"{symbol}: Binance no longer shows a position the bot doesn't track (closed, or now in the bot's ledger).")

    async def _process_untracked_close_requests(self) -> None:
        """Closes untracked positions the dashboard asked to close, with a
        reduce-only market order sized from Binance's current position."""
        async with AsyncSessionLocal() as session:
            symbols = [r[0] for r in (await session.execute(text(
                "SELECT symbol FROM untracked_positions WHERE close_requested"
            ))).fetchall()]
        if not symbols:
            return
        live = {p["symbol"]: float(p.get("positionAmt", p.get("size", 0)) or 0) for p in await self.broker.get_positions()}
        tracked = {snap.symbol for snap in self.position_store.all_open()}
        for symbol in symbols:
            error = None
            qty = live.get(symbol, 0.0)
            if symbol in tracked:
                error = "The bot now tracks this position -- close it from its position card."
            elif qty:
                try:
                    await self.kill_switch.close_untracked_position(symbol, qty)
                    logger.critical(f"[UNTRACKED POSITION] Closing {symbol} ({qty}) at market, as requested from the dashboard.")
                except Exception as e:
                    error = f"Binance refused the close: {e}"[:255]
            async with AsyncSessionLocal() as session:
                await session.execute(text(
                    "UPDATE untracked_positions SET close_requested = FALSE, close_error = :error WHERE symbol = :symbol"
                ), {"error": error, "symbol": symbol})
                await session.commit()

    async def _poll_custom_watchlist(self):
        """
        Every 30s, checks for symbols the dashboard has added to (or
        removed from) the watchlist_symbols table and updates the live WS
        subscription accordingly. apps/api/api_server.py already validates
        a symbol's existence before it's ever persisted, so re-validating
        here is defense-in-depth (e.g. a symbol delisted after being
        added) rather than the primary safety check.
        """
        while self.is_running:
            try:
                await self._sync_ws_subscription()
            except Exception as e:
                logger.error(f"Custom watchlist poll failed: {e}")
            await asyncio.sleep(30)

    async def _sync_ws_subscription(self) -> None:
        """Brings the WS subscription in line with bot symbols + dashboard watchlist."""
        async with AsyncSessionLocal() as session:
            repo = TradingRepository(session)
            custom_symbols = await repo.list_watchlist_symbols()

        desired = {s.upper() for s in self.symbols} | {s.upper() for s in custom_symbols}
        current = {s.upper() for s in self.ws_adapter.symbols}

        if desired != current:
            newly_added = desired - current
            validated = set()
            for symbol in newly_added:
                if await symbol_exists_on_binance(symbol):
                    validated.add(symbol)
                else:
                    logger.warning(
                        f"Watchlist symbol {symbol} failed Binance validation — "
                        f"not adding to the live subscription."
                    )
            # Keep whatever's still desired out of the current set
            # (drops anything removed from the DB), plus newly
            # validated additions.
            final_set = (current & desired) | validated
            if final_set != current:
                self.ws_adapter.update_symbols(sorted(final_set))

    # ------------------------------------------------------------------
    # Market data handling
    # ------------------------------------------------------------------
    async def handle_message(self, msg: dict):
        """Callback for processing raw WebSocket payloads from Binance."""
        stream_name = msg.get("stream", "")
        data = msg.get("data", {})

        if not data:
            return

        try:
            if "ticker" in stream_name:
                symbol = data.get("s")
                price = float(data.get("c", 0))
                # Binance's 24hrTicker payload already carries the real
                # percent change ("P") — previously never extracted, so
                # the dashboard's ticker bar showed hardcoded, frozen
                # percentages next to otherwise-live prices.
                change_pct = float(data.get("P", 0) or 0)
                event_time = data.get("E") or int(time.time() * 1000)

                self.quality_guard.validate_tick(symbol, price, event_time)
                self.mark_prices[symbol] = price

                if isinstance(self.broker, PaperBrokerClient):
                    self.broker.update_mock_price(symbol, price)

                await self._maybe_broadcast_tick(symbol, price, change_pct)
                self._note_live_price(symbol, price)
                logger.debug(f"[TICK] {symbol} @ {price} ({change_pct:+.2f}%)")

            elif "kline" in stream_name:
                kline = data.get("k", {})
                if kline.get("x", False):
                    symbol = kline.get("s")
                    open_, high, low, close = (
                        float(kline.get("o")), float(kline.get("h")),
                        float(kline.get("l")), float(kline.get("c")),
                    )
                    volume = float(kline.get("v"))

                    self.quality_guard.validate_candle(symbol, open_, high, low, close, volume)
                    logger.info(f"[CANDLE CLOSED] {symbol} | Close: {close}")
                    self._last_candle_at = time.monotonic()

                    candle_event = CandleEvent(
                        symbol=symbol,
                        interval=kline.get("i"),
                        open=open_, high=high, low=low, close=close,
                        volume=volume,
                        is_closed=True,
                        timestamp=utcfromtimestamp(kline.get("T", 0) / 1000.0),
                    )

                    await self.aggregator.add_candle(candle_event)
                    held = self._held_candles.get(symbol)
                    if held is not None:
                        # This coin's missed candles are still being filled in.
                        held.append(candle_event)
                        return
                    signals = await self.feature_engine.process_candle(candle_event)
                    # Handled by _signal_worker, not here: acting on a signal
                    # awaits broker calls (up to a 10 s timeout), and this
                    # handler is the market-data socket's only reader -- one
                    # slow order used to hold up ticks and candles for every
                    # coin.
                    for signal in signals:
                        self._enqueue_signal(signal, candle_event.timestamp)

        except DataQualityError as e:
            logger.warning(f"Data quality check failed, message dropped: {e}")
        except Exception as e:
            logger.error(f"Error processing WS message: {e}")

    # ------------------------------------------------------------------
    # SIGNALS  (off the market-data socket -- see handle_message)
    # ------------------------------------------------------------------
    def _enqueue_signal(self, signal: SignalEvent, candle_closed_at) -> None:
        try:
            self._signal_queue.put_nowait((signal, candle_closed_at))
        except asyncio.QueueFull:
            logger.error(f"[SIGNAL DROPPED] {signal.symbol} ({signal.strategy_id}): signal queue full.")
            self.signal_recorder.record(signal, "skipped", skip_reason="signal queue full")

    async def _signal_worker(self) -> None:
        """Acts on queued signals one at a time, in the order they arrived."""
        while self.is_running:
            signal, candle_closed_at = await self._signal_queue.get()
            try:
                await self._process_signal(signal, candle_closed_at)
            except Exception as e:
                logger.error(f"Signal handling failed for {signal.symbol} ({signal.strategy_id}): {e}")
            finally:
                self._signal_queue.task_done()

    async def _process_signal(self, signal: SignalEvent, candle_closed_at) -> None:
        # A signal from a candle that closed a while ago describes prices
        # that have moved on -- drop it rather than enter at a stale level.
        age = (utcnow() - candle_closed_at).total_seconds()
        if age > settings.STALE_SIGNAL_SECONDS:
            reason = f"stale: its candle closed {age:.0f}s ago"
            logger.warning(f"[SIGNAL DROPPED] {signal.symbol} {signal.side.value} {reason}")
            self.signal_recorder.record(signal, "skipped", skip_reason=reason)
            return

        # Only risk capital on the signals the strategy is most sure about --
        # low-confidence signals still show up in the dashboard's signal feed
        # (for judging strategy hit-rate) but are not traded. Raised after
        # most concurrently-open positions were sitting at a loss at once.
        # Threshold is live-adjustable from the dashboard's Risk tab -- see
        # _poll_min_signal_confidence.
        strategy = self._bot_map.get(signal.bot_id)
        if strategy is not None and not getattr(strategy, "config_loaded", True):
            reason = "bot settings not loaded yet"
            logger.warning(f"[SIGNAL SKIPPED] {signal.symbol} {signal.side.value} bot={signal.bot_id}: {reason}")
            self.signal_recorder.record(signal, "skipped", skip_reason=reason)
            return

        traded = signal.confidence >= self.min_signal_confidence
        skip_reason = None
        if traded and signal.side == OrderSide.SELL and not self.allow_short_positions:
            # A SELL signal here always means "open a short" -- submit_entry
            # is only ever called for new entries (gated on is_flat), never
            # for closing an existing long. Long-only until the Risk tab's
            # toggle turns shorts on.
            traded = False
            skip_reason = "short positions disabled"
        if traded:
            outcome = await self.order_manager.submit_entry(signal)
            if outcome is not None and outcome.client_order_id:
                self.signal_recorder.record(signal, "submitted", client_order_id=outcome.client_order_id)
            else:
                self.signal_recorder.record(signal, "blocked", skip_reason=outcome.blocked_reason if outcome else None)
        else:
            skip_reason = skip_reason or (
                f"confidence {signal.confidence:.0%} < "
                f"{self.min_signal_confidence:.0%} threshold"
            )
            logger.info(f"[SIGNAL SKIPPED] {signal.symbol} {signal.side.value} {skip_reason}")
            self.signal_recorder.record(signal, "skipped", skip_reason=skip_reason)
        await self._notify_signal(signal, traded)

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------
    async def start(self):
        """Initializes background tasks and opens the WebSocket connection."""
        # Claim the singleton lock before anything else — refuses to start
        # a second instance while another one's heartbeat is still fresh.
        # Directly targets a bug that let two trading_engine.py processes
        # run against the same live account at once (confirmed live: this
        # flipped a real exchange position LONG/SHORT/LONG/SHORT four
        # times in ~40 minutes before it was caught by hand).
        self._singleton_instance_id = await claim_singleton("trading_engine")

        self.is_running = True
        # First, so every alert from here on is delivered in the background.
        self._loops.start("alerts", run_alert_worker)
        # Straight after claiming the lock, before the (slow) startup work:
        # warm-up alone takes 30-60 s, longer than the 30 s after which
        # another instance may claim a lock whose heartbeat went quiet.
        self._loops.start("heartbeat", lambda: heartbeat_loop(
            "trading_engine", self._singleton_instance_id, lambda: self.is_running,
            on_lost=self._on_lock_lost, on_lapse=self._on_lock_lapse,
        ))
        logger.info(f"Starting Trading Engine | Mode: {settings.TRADING_MODE} | Testnet: {settings.BINANCE_TESTNET}")
        if is_mainnet(settings):
            logger.critical("[MAINNET] Trading engine starting on the REAL Binance account.")
            await send_alert("Trading engine started on the REAL Binance account",
                             "TRADING_MODE=live, BINANCE_TESTNET=False, mainnet confirmed in .env. Orders use real money.")
        logger.info(f"Subscribed Symbols: {self.symbols}")

        await self.broker.start()

        # Startup recovery: seed the position ledger from the DB (the
        # authoritative source of truth for both paper and live) before a
        # single new signal is processed, then resolve any order left
        # ambiguous by a prior crash or broker timeout.
        await self.position_store.load_from_db()
        # Before any signal can be evaluated: an emergency stop that was
        # active when the engine went down still blocks entries, and an
        # account setting the bot can't trade with is caught up front.
        await self._sync_kill_switch_flag()
        await self._check_account_modes()
        await self._load_risk_limits()
        await self.order_manager.resolve_stale_orders()
        # Also the broker's side, before the (slow) warm-up: Resume needs a
        # recent reconcile, and the periodic sweep only starts after warm-up.
        try:
            await self.order_manager.reconcile_broker_state()
        except Exception as e:
            logger.error(f"Broker-state reconciliation at start failed (the periodic sweep retries): {e}")
        # Only now, with the ledger loaded: a fill-stream reconnect reconciles
        # at once (anything missed before this point, startup just resolved).
        self.broker.set_resync_handler(self._resync_with_broker)
        # Before any candle can produce a signal: each bot's real status and
        # settings (strategies are built paused and unsized -- build_strategy).
        # A failed read leaves them so; the pollers retry.
        try:
            await self._apply_bot_statuses()
        except Exception as e:
            logger.error(f"Reading bot statuses at start failed (bots stay paused until the next poll): {e}")
        for strategy in self.active_strategies:
            if hasattr(strategy, "refresh_config"):
                try:
                    await _load_strategy_config(strategy)
                except Exception as e:
                    logger.error(f"Config load failed for bot {strategy.bot_id} at start (not traded until it loads): {e}")
        await self._warm_up(self.active_strategies)
        await self._publish_roster()

        self._loops.start("poll_position_reconciliation", self._poll_position_reconciliation)
        self._loops.start("candle_flush", self.aggregator.run_periodic_flush)
        self._loops.start("sync_strategy_configs", self._sync_strategy_configs)
        self._loops.start("emergency_loop", self._emergency_loop)            # ← emergency stop / close-all / resume requests
        self._loops.start("publish_engine_health", self._publish_engine_health)
        self._loops.start("measure_binance_latency", self._measure_binance_latency)  # the dashboard's Binance latency
        self._loops.start("poll_account_modes", self._poll_account_modes)
        self._loops.start("watch_monitor", lambda: watch_heartbeat(
            "monitor_loop", lambda: self.is_running,
            consequence="The daily loss limit isn't being checked, and its close-all can't trigger, until it's running again.",
        ))
        self._loops.start("poll_allow_short_positions", self._poll_allow_short_positions)  # ← bridges the Risk tab's short-positions toggle
        self._loops.start("poll_dynamic_sizing", self._poll_dynamic_sizing)      # ← bridges the Risk tab's dynamic-sizing toggle
        self._loops.start("poll_min_signal_confidence", self._poll_min_signal_confidence)  # ← bridges the Risk tab's confidence slider
        self._loops.start("poll_risk_limits", self._poll_risk_limits)         # ← bridges the Risk tab's position/margin controls
        self._loops.start("poll_order_execution", self._poll_order_execution)     # ← bridges the Risk tab's order types and exposure cap
        self._loops.start("periodic_limit_entry_expiry", self._periodic_limit_entry_expiry)  # ← cancels limit entries past their timeout
        if self._healthcheck.enabled:
            self._loops.start("ping_healthcheck", self._ping_healthcheck)     # ← outside-in uptime check (healthchecks.io)
        self._loops.start("poll_bot_commands", self._poll_bot_commands)       # ← bridges UI bot actions
        self._loops.start("poll_bot_roster", self._poll_bot_roster)         # ← picks up bots created/deleted/edited in the dashboard
        self._loops.start("poll_manual_close_requests", self._poll_manual_close_requests)  # ← bridges the "Market Close Position" button
        self._loops.start("poll_take_profit_update_requests", self._poll_take_profit_update_requests)  # ← bridges the "Edit Take Profit" action
        self._loops.start("poll_stop_loss_update_requests", self._poll_stop_loss_update_requests)  # ← bridges the "Edit Stop Loss" action
        self._loops.start("poll_position_timeouts", self._poll_position_timeouts)      # ← force-closes past a bot's max_hold_minutes
        self._loops.start("poll_trailing_stops", self._poll_trailing_stops)      # ← ratchets SL tighter once a bot's trailing stop is armed
        self._loops.start("periodic_reconciliation", self._periodic_reconciliation)
        self._loops.start("periodic_broker_reconciliation", self._periodic_broker_reconciliation)  # ← bidirectional broker-vs-DB order sweep
        self._loops.start("poll_funding_fees", self._poll_funding_fees)        # ← persists real funding-fee settlements for equity
        self._loops.start("periodic_naked_position_guard", self._periodic_naked_position_guard)  # ← re-arms a missing SL/TP leg (D11)
        self._loops.start("poll_custom_watchlist", self._poll_custom_watchlist)   # ← bridges dashboard-added watchlist coins
        self._loops.start("signal_recorder", self.signal_recorder.run)       # ← stores signals for Signal Analytics
        self._loops.start("signal_worker", self._signal_worker)
        self._loops.start("dashboard_publisher", self._publish_to_dashboard)  # ← ticks/signals/logs to the dashboard
        self._loops.start("live_price_writer", self._write_live_prices)  # ← live_prices, all coins every 2 s            # ← acts on signals off the market-data socket

        self.ws_adapter.on_reconnected = self._on_market_data_reconnected
        await self.ws_adapter.connect(self.handle_message)

    async def _on_lock_lapse(self, lapsed: bool) -> None:
        """The heartbeat couldn't be renewed for a while: another instance may
        soon claim the lock, so no new entries until renewal succeeds."""
        if lapsed:
            self.order_manager.entries_paused_reason = "engine lock lease lapsed"
            logger.critical("[LOCK] Heartbeat lapsed -- new entries paused until it renews.")
        elif self.order_manager.entries_paused_reason == "engine lock lease lapsed":
            self.order_manager.entries_paused_reason = None
            logger.warning("[LOCK] Heartbeat renewed -- entries allowed again.")

    async def _on_lock_lost(self) -> None:
        """Another engine owns the account now. Stop trading and exit rather
        than run two engines against the same positions."""
        self.order_manager.entries_paused_reason = "another engine instance holds the lock"
        logger.critical("[LOCK LOST] Another trading engine took over -- this instance stops trading and exits.")
        try:
            await asyncio.wait_for(self.stop(), timeout=10)
        except Exception as e:
            logger.error(f"Clean shutdown after losing the lock failed: {e}")
        await flush_alerts(5)                   # its "lock taken over" alert goes out first
        os._exit(3)

    async def _apply_dynamic_sizing(self, strategy, max_concurrent: int, max_aggregate_notional_pct: float, equity_baseline: float) -> None:
        """
        Overrides this strategy's in-memory investment_amount with a value
        derived from the SAME aggregate budget Max Margin Utilization /
        Max Concurrent Trades already enforce, instead of whatever's
        manually set in bot_configs -- see _compute_dynamic_investment_amount
        for the actual formula and /api/settings/dynamic-sizing's docstring
        for the reasoning.

        Mutates strategy.config directly (never bot_configs itself), so
        disabling the toggle instantly reverts every bot to its manually
        configured investment_amount on the very next refresh -- nothing
        written here is persisted.
        """
        leverage = float(strategy.config.get("leverage") or 5.0)
        strategy.config["investment_amount"] = _compute_dynamic_investment_amount(
            leverage, max_concurrent, max_aggregate_notional_pct, equity_baseline,
        )

    async def _sync_strategy_configs(self):
        """Periodically fetches updated bot constraints from the database."""
        while self.is_running:
            dynamic_sizing_snapshot = None
            # Sized from the validated limits; while they're missing or out of
            # range, entries are refused anyway (see _load_risk_limits).
            if self.dynamic_sizing_enabled and not self.order_manager.risk_settings_block_reason:
                try:
                    async with AsyncSessionLocal() as session:
                        repo = TradingRepository(session)
                        current_equity = await repo.get_risk_equity(self.broker, settings.INITIAL_PAPER_BALANCE)
                        equity_baseline = await repo.get_or_create_daily_baseline(current_equity)
                    limits = self.risk_manager.limits
                    dynamic_sizing_snapshot = (
                        limits.max_concurrent_positions, limits.max_aggregate_notional_pct, equity_baseline,
                    )
                except Exception as e:
                    logger.error(f"Dynamic sizing snapshot failed (bots keep their last known investment_amount this cycle): {e}")

            for strategy in self.active_strategies:
                if hasattr(strategy, "refresh_config"):
                    try:
                        await _load_strategy_config(strategy)
                        if dynamic_sizing_snapshot is not None:
                            await self._apply_dynamic_sizing(strategy, *dynamic_sizing_snapshot)
                    except Exception as e:
                        logger.error(f"Config sync failed for {strategy.strategy_id}: {e}")
            await asyncio.sleep(60)

    async def stop(self):
        """Gracefully shuts down the engine."""
        logger.info("Initiating graceful shutdown...")
        self.is_running = False
        self.ws_adapter.stop()
        self.aggregator.stop()
        await self.aggregator.flush()
        self.signal_recorder.is_running = False
        await self.signal_recorder.flush()
        await self.broker.stop()
        if self._http_client is not None:
            await self._http_client.aclose()
        await flush_alerts(5)
        logger.info("Shutdown complete.")


async def main():
    try:
        require_alerts_in_live_mode()
        require_mainnet_confirmation(settings)
        check_env_limits(settings)
    except ConfigurationError as e:
        logger.critical(f"Not starting: {e}")
        raise SystemExit(2)
    enable_dashboard_notifications()

    # What the active strategies trade -- built from the `bots` table (see
    # load_bots_from_db() above); _poll_bot_roster keeps it current after
    # startup.
    active_strategies = await load_bots_from_db()
    trading_symbols = sorted({s.symbol for s in active_strategies})
    logger.info(f"Loaded {len(active_strategies)} bots from the database, trading {len(trading_symbols)} distinct symbols.")

    watchlist_only = [s for s in WATCHLIST_ONLY_SYMBOLS if s not in trading_symbols]
    engine = TradingEngine(
        symbols=trading_symbols + watchlist_only,
        active_strategies=active_strategies,
        watchlist_only_symbols=WATCHLIST_ONLY_SYMBOLS,
    )
    try:
        await engine.start()
    except asyncio.CancelledError:
        logger.info("Engine task cancelled.")
    finally:
        await engine.stop()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("Application interrupted by user (Ctrl+C). Shutting down...")
