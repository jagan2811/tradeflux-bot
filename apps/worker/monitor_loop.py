import asyncio
import os
import time
from datetime import datetime
from typing import Dict, Optional, Tuple

from sqlalchemy import text

from core.logging import setup_logger, enable_dashboard_notifications
from core.time_utils import trading_day_start, utcnow
from core.config.settings import settings
from core.healthchecks import PING_EVERY_SECONDS, HealthcheckPinger
from core.alerting import flush_alerts, require_alerts_in_live_mode, run_alert_worker, send_alert
from core.exceptions import ConfigurationError, EquityUnavailableError
from core.singleton_lock import claim_singleton, heartbeat_loop, watch_heartbeat
from core.task_supervisor import TaskSupervisor
from database.connection import AsyncSessionLocal
from database.repository import TradingRepository
from execution.brokers.binance_rest import BinanceRestClient
from monitoring import anomaly_scanner
from risk import emergency_events, peak_drawdown
from risk.limits import RISK_SETTING_BOUNDS, check_env_limits
from risk.margin import margin_level, margin_ratio

logger = setup_logger("MonitorLoop")

_NOTHING_WARNED = object()


class SystemMonitor:
    """
    Independent watchdog process for periodic systemic checks: a real,
    DB-driven daily-drawdown kill switch (replacing the old hardcoded mock
    balances) and a staleness check on orders that should have already
    been resolved by the trading engine's own reconciliation loop.

    Deliberately does NOT hold a full broker (no OrderManager, no
    user-data-stream, no singleton-locked trading identity) -- the DB
    (order_executions + positions) is the authoritative ledger for both
    paper and live trading, so this process can watch — and, if needed,
    trip the shared kill switch flag — even if the trading engine process
    itself is hung or has crashed. In live mode it does hold a bare,
    read-only BinanceRestClient (REST calls only, no listenKey/websocket,
    no order placement capability) purely to ask Binance the account's
    real equity for the drawdown check -- see _get_equity's docstring for
    why the local ledger alone is not trustworthy for that.
    """

    def __init__(self):
        self.is_running = False
        # Read-only; None in paper mode, where there's no real exchange
        # balance to ask and get_risk_equity falls back to the local
        # ledger. Lazily opens its own httpx client on first use (see
        # BinanceRestClient._client_or_raise) -- no explicit start()/stop()
        # lifecycle needed here.
        self._rest_client = BinanceRestClient() if settings.TRADING_MODE == "live" else None
        # Consecutive drawdown checks that couldn't read equity -- see
        # _check_global_drawdown's alert once this reaches EQUITY_ALERT_AFTER.
        self._equity_failures = 0
        # Outside-in uptime check (core/healthchecks.py): pinged while the
        # daily loss check runs; a failure with its reason when it can't.
        self._healthcheck = HealthcheckPinger("drawdown monitor", settings.HEALTHCHECK_MONITOR_URL)
        self._last_check_ok_at: Optional[float] = None
        self._last_check_error: Optional[str] = None
        # The unusable daily-loss-limit value last logged (see _drawdown_limit).
        self._warned_drawdown_setting = _NOTHING_WARNED
        # emergency event id -> (problem kind, monotonic time of its last
        # alert), while it needs a human (see _check_emergency_requests).
        self._emergency_alerts: Dict[int, Tuple[str, float]] = {}
        # Its background loops, restarted (and alerted on) if one ever ends
        # while the monitor runs -- see core/task_supervisor.py.
        self._loops = TaskSupervisor("monitor_loop", lambda: self.is_running)
        # The margin-ratio watch (_check_margin_ratio): the level last alerted
        # ("warn"/"critical"/None), when, and the cached Multi-Assets Mode.
        self._margin_level: Optional[str] = None
        self._margin_alerted_at = 0.0
        self._multi_assets: Optional[Tuple[bool, float]] = None
        # The market-data watch (_check_market_data): monotonic time it went
        # stale (None while fresh) and of its last alert.
        self._market_data_stale_since: Optional[float] = None
        self._market_data_alerted_at = 0.0

    async def _get_equity(self, session) -> float:
        # get_risk_equity prefers the broker's real equity (live mode)
        # over the locally-simulated ledger -- see its docstring in
        # database/repository.py for why the local ledger alone (starting
        # balance + realized PnL - commission + unrealized PnL) is not a
        # safe number for the drawdown kill switch to trust: it never
        # sees funding fees, manual transfers, or Binance's own cross-
        # asset mark price, and has been confirmed live to drift from the
        # real account by hundreds of dollars. use_live_prices=True (for
        # the local-ledger fallback path only) marks unrealized PnL
        # against the latest WS tick rather than the last 1-minute candle
        # close -- crypto can move meaningfully within a single candle.
        repo = TradingRepository(session)
        return await repo.get_risk_equity(self._rest_client, settings.INITIAL_PAPER_BALANCE, use_live_prices=True)

    @staticmethod
    def _trading_day_start_utc() -> datetime:
        """Start of today's trading day (the same UTC day daily_equity_snapshots
        uses), as naive UTC to compare with emergency_events.created_at."""
        return trading_day_start()

    async def _check_peak_drawdown(self, session, equity: float) -> None:
        """
        Raises the stored equity peak, and blocks new entries (with an alert,
        once) when equity has fallen the limit (the Risk tab's, else .env's)
        below it -- the multi-day limit the daily one can't be (see
        risk/peak_drawdown.py). The block stays until it's reset from the
        Risk tab. Never raises: the daily check runs either way.
        """
        try:
            peak = await peak_drawdown.raise_peak(session, equity)
            state = await peak_drawdown.read_state(session)
            if state["breached"]:
                return
            limit = state["limit"]
            if peak_drawdown.breaches(peak, equity, limit):
                await peak_drawdown.mark_breached(session)
                message = peak_drawdown.breach_message(peak, equity, limit)
                logger.critical(f"[DRAWDOWN LIMIT] {message}")
                await send_alert("Drawdown limit hit -- entries blocked", message)
        except Exception as e:
            await session.rollback()
            logger.error(f"Drawdown-from-peak check failed: {e}")

    def _drawdown_limit(self, saved) -> float:
        """
        The daily loss limit to check against: the Risk tab's, when it's set
        and in range. Otherwise (the engine refuses entries meanwhile) the
        .env default kept inside the same range -- an out-of-range value
        such as 5.0 (500%) would never trigger the close-all, and 0 would
        trigger it at once.
        """
        _, lowest, highest = RISK_SETTING_BOUNDS["max_daily_drawdown_pct"]
        try:
            value = float(saved) if saved is not None else None
        except (TypeError, ValueError):
            value = None
        if value is not None and lowest <= value <= highest:
            self._warned_drawdown_setting = _NOTHING_WARNED
            return value
        fallback = max(lowest, min(settings.MAX_DAILY_DRAWDOWN_PCT, highest))
        if saved != self._warned_drawdown_setting:
            self._warned_drawdown_setting = saved
            logger.error(f"Daily loss limit setting is {'missing' if saved is None else f'{saved!r}, out of range'}; "
                         f"checking against {fallback:.0%} until it's saved on the Risk tab.")
        return fallback

    # Checks in a row (MONITOR_LOOP_INTERVAL_SECONDS apart, ~15 s) that
    # couldn't read equity before alerting that the daily loss limit isn't
    # being checked. The engine blocks entries on its own meanwhile.
    EQUITY_ALERT_AFTER = 3

    async def _check_global_drawdown(self):
        """
        Computes real equity and compares it against today's recorded
        starting baseline. On a breach it requests a close-all (stop new
        entries, then close every position -- risk/emergency_events.py),
        once per trading day: the breach persists after the positions are
        closed, and a new request every 5 s would only pile up events. A
        close-all that failed is requested again on the next tick.
        """
        try:
            async with AsyncSessionLocal() as session:
                try:
                    current_equity = await self._get_equity(session)
                except EquityUnavailableError as e:
                    self._last_check_error = f"account equity can't be read from Binance ({e})"
                    self._equity_failures += 1
                    logger.error(f"Drawdown check skipped: {e}")
                    if self._equity_failures == self.EQUITY_ALERT_AFTER:
                        await send_alert(
                            "Daily loss limit can't be checked",
                            f"Account equity couldn't be read from Binance for {self._equity_failures} checks in a row "
                            f"({e}). New entries are blocked until it can; open positions keep their take-profits.",
                        )
                    return
                if self._equity_failures >= self.EQUITY_ALERT_AFTER:
                    await send_alert("Daily loss limit check restored", "Account equity can be read from Binance again.")
                self._equity_failures = 0
                self._last_check_ok_at, self._last_check_error = time.monotonic(), None
                await self._check_peak_drawdown(session, current_equity)
                repo = TradingRepository(session)
                baseline = await repo.get_or_create_daily_baseline(current_equity)

                if baseline <= 0:
                    return

                # Dashboard-editable (Risk tab's "Max Daily Drawdown" pill,
                # POST /api/settings/risk-limits) -- read fresh every tick so
                # a change takes effect within one MONITOR_LOOP_INTERVAL_SECONDS,
                # no restart needed. Falls back to the static .env default
                # until a value has ever been saved from the dashboard.
                limit_row = await session.execute(
                    text("SELECT value FROM system_settings WHERE key = 'max_daily_drawdown_pct'")
                )
                max_drawdown_pct = self._drawdown_limit(limit_row.scalar())

                drawdown_pct = (baseline - current_equity) / baseline
                if drawdown_pct >= max_drawdown_pct:
                    if await emergency_events.close_all_requested_since(session, self._trading_day_start_utc()):
                        return
                    logger.critical(
                        f"Daily drawdown breached: {drawdown_pct * 100:.2f}% "
                        f"(limit {max_drawdown_pct * 100:.0f}%, baseline=${baseline:,.2f}, current=${current_equity:,.2f}). "
                        f"Requesting close-all."
                    )
                    await emergency_events.request_action(session, emergency_events.CLOSE_ALL, "drawdown_monitor")
                else:
                    logger.debug(
                        f"Drawdown check OK: {drawdown_pct * 100:.2f}% "
                        f"(limit {max_drawdown_pct * 100:.0f}%, equity=${current_equity:,.2f})"
                    )
        except Exception as e:
            self._last_check_error = f"daily loss check failed: {e}"
            logger.error(f"Error checking global drawdown: {e}")

    async def _ping_healthcheck(self):
        """Every minute: healthy if the daily loss check succeeded within the
        last minute, else a failure with the latest reason. Waits for the
        first checks after a start before reporting."""
        await asyncio.sleep(30)
        while self.is_running:
            age = time.monotonic() - self._last_check_ok_at if self._last_check_ok_at is not None else None
            ok = age is not None and age <= PING_EVERY_SECONDS
            reason = None if ok else (self._last_check_error or "the daily loss check hasn't run")
            down = self._loops.down()
            if ok and down:
                ok, reason = False, f"background loops down: {', '.join(down)}"
            await self._healthcheck.ping(ok=ok, reason=reason)
            await asyncio.sleep(PING_EVERY_SECONDS)

    async def _check_stale_orders(self):
        """
        Independent staleness watchdog. The trading engine runs its own
        reconciliation loop (OrderManager.resolve_stale_orders, every
        RECONCILE_INTERVAL_SECONDS) — if orders are STILL stale well past
        that, the engine process itself may be hung, which this separate
        process can detect and alert on even though it can't fix it.
        """
        try:
            async with AsyncSessionLocal() as session:
                repo = TradingRepository(session)
                stale = await repo.get_stale_orders(older_than_seconds=settings.STALE_ORDER_TIMEOUT_SECONDS * 4)
                if stale:
                    logger.critical(
                        f"{len(stale)} order(s) have been stale for over "
                        f"{settings.STALE_ORDER_TIMEOUT_SECONDS * 4:.0f}s — the trading engine's own "
                        f"reconciliation loop should have resolved these by now. It may be hung or down."
                    )
        except Exception as e:
            logger.error(f"Error checking stale orders: {e}")

    MARGIN_CHECK_SECONDS = 60
    MARGIN_REMIND_SECONDS = 1800
    MULTI_ASSETS_RECHECK_SECONDS = 600

    async def _margin_watch_loop(self):
        while self.is_running:
            await self._check_margin_ratio()
            await asyncio.sleep(self.MARGIN_CHECK_SECONDS)

    async def _check_margin_ratio(self) -> None:
        """
        Reads how close the account is to liquidation (risk/margin.py), stores
        it for the dashboard, and alerts once it reaches MARGIN_WARN_RATIO or
        MARGIN_CRITICAL_RATIO: on reaching a level, every
        MARGIN_REMIND_SECONDS while there, and once it's back below. Live
        mode only; a failed read is logged and retried next time.
        """
        if self._rest_client is None:
            return
        try:
            now = time.monotonic()
            if self._multi_assets is None or now - self._multi_assets[1] > self.MULTI_ASSETS_RECHECK_SECONDS:
                self._multi_assets = (await self._rest_client.get_multi_assets_mode(), now)
            ratio, where = margin_ratio(await self._rest_client.get_account(), self._multi_assets[0])
        except Exception as e:
            logger.warning(f"Margin-ratio check failed (retried next minute): {e}")
            return

        try:
            async with AsyncSessionLocal() as session:
                for key, value in (("margin_ratio", min(ratio, 99.0)), ("margin_ratio_at", time.time())):
                    await session.execute(text("""
                        INSERT INTO system_settings (key, value) VALUES (:key, :value)
                        ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value
                    """), {"key": key, "value": value})
                await session.commit()
        except Exception as e:
            logger.warning(f"Couldn't record the margin ratio: {e}")

        level, now = margin_level(ratio), time.monotonic()
        if level is None:
            if self._margin_level is not None:
                self._margin_level = None
                await send_alert("Margin ratio back to normal", f"Margin ratio is back to {ratio:.0%}.")
            return
        if level != self._margin_level or now - self._margin_alerted_at >= self.MARGIN_REMIND_SECONDS:
            self._margin_level, self._margin_alerted_at = level, now
            on = "the account" if where == "account" else f"{where} margin"
            message = (
                f"Margin ratio is {ratio:.0%} on {on} -- Binance liquidates at 100%. "
                + ("Reduce exposure now: close positions or add margin." if level == "critical"
                   else "Consider closing positions or adding margin.")
            )
            logger.critical(f"[MARGIN] {message}")
            await send_alert("Margin ratio critical" if level == "critical" else "Margin ratio high", message)

    # The market-data watch (_check_market_data): a coin is stale once its
    # newest stored 1m candle is older than this, and an alert goes out when
    # at least MARKET_DATA_STALE_SHARE of the engine's coins are -- an outage,
    # not one quiet coin.
    MARKET_DATA_CHECK_SECONDS = 60
    MARKET_DATA_STALE_SECONDS = 300
    MARKET_DATA_STALE_SHARE = 0.2
    MARKET_DATA_REMIND_SECONDS = 1800

    async def _market_data_watch_loop(self):
        while self.is_running:
            await self._check_market_data()
            await asyncio.sleep(self.MARKET_DATA_CHECK_SECONDS)

    # A coin just added to the engine (a new bot, or every coin after an
    # engine restart) has no fresh candle until the feed is subscribed and a
    # minute closes -- 3 Oct 2026: "86 of 100 coins" alerted right after bots
    # were added. Coins join the check once they've been loaded this long.
    MARKET_DATA_ROSTER_GRACE_SECONDS = MARKET_DATA_STALE_SECONDS + 120

    async def _candle_ages(self) -> Dict[str, Optional[float]]:
        """Seconds since each of the engine's coins last stored a 1m candle
        (None: none in the last day), for coins loaded at least
        MARKET_DATA_ROSTER_GRACE_SECONDS ago."""
        async with AsyncSessionLocal() as session:
            rows = (await session.execute(text("""
                SELECT r.symbol, EXTRACT(EPOCH FROM (NOW() AT TIME ZONE 'UTC' - MAX(c.timestamp))) AS age
                FROM (SELECT symbol FROM engine_bots GROUP BY symbol
                      HAVING MIN(loaded_at) <= NOW() AT TIME ZONE 'UTC' - make_interval(secs => :grace)) r
                LEFT JOIN candlesticks c ON c.symbol = r.symbol AND c.interval = '1m'
                     AND c.timestamp > NOW() AT TIME ZONE 'UTC' - INTERVAL '1 day'
                GROUP BY r.symbol
            """), {"grace": self.MARKET_DATA_ROSTER_GRACE_SECONDS})).fetchall()
        return {symbol: float(age) if age is not None else None for symbol, age in rows}

    async def _check_market_data(self) -> None:
        """
        Alerts when the trading engine stops getting prices. On 2-3 Oct 2026
        it went 11 hours without a usable price -- connected, receiving
        messages, but every one ~100 s late and dropped -- and nothing alerted:
        the socket's own alert counts failed connects, and every connect
        succeeded. This looks at the result instead: fresh candles in the DB.
        Alerts on going stale, every MARKET_DATA_REMIND_SECONDS while stale,
        and once on recovery. A failed read is logged and retried.
        """
        try:
            ages = await self._candle_ages()
        except Exception as e:
            logger.warning(f"Market-data check failed (retried next minute): {e}")
            return
        if not ages:
            return  # the engine hasn't published its coins yet
        stale = sorted(s for s, age in ages.items() if age is None or age > self.MARKET_DATA_STALE_SECONDS)
        known = [age for age in ages.values() if age is not None]
        newest = min(known) if known else None
        now = time.monotonic()

        if len(stale) < max(1, self.MARKET_DATA_STALE_SHARE * len(ages)):
            if self._market_data_stale_since is not None:
                minutes = (now - self._market_data_stale_since) / 60
                self._market_data_stale_since = None
                await send_alert("Market data back", f"Fresh prices again after about {minutes:.0f} min without "
                                                     f"them. Signals and new entries resume.")
            return

        if self._market_data_stale_since is None:
            self._market_data_stale_since = now
        elif now - self._market_data_alerted_at < self.MARKET_DATA_REMIND_SECONDS:
            return
        self._market_data_alerted_at = now
        last = f"the newest is {newest / 60:.0f} min old" if newest is not None else "none in the last day"
        shown = ", ".join(stale[:10]) + (f" and {len(stale) - 10} more" if len(stale) > 10 else "")
        message = (
            f"No new 1-minute candle for {len(stale)} of {len(ages)} coins in over "
            f"{self.MARKET_DATA_STALE_SECONDS // 60} min ({last}): {shown}. The trading engine isn't seeing "
            f"live prices, so no signals or new entries. Take-profits already on Binance still work. "
            f"Check logs/trading_engine.log for WebSocket errors or 'too old' drops."
        )
        logger.critical(f"[MARKET DATA] {message}")
        await send_alert("Market data stopped", message)

    # The emergency-request watch: how often it looks, and how often it
    # reminds while a request still needs a human.
    EMERGENCY_WATCH_SECONDS = 5
    EMERGENCY_REMIND_SECONDS = 300

    async def _emergency_watch_loop(self):
        """Its own task, so a slow equity read in the main loop never delays it."""
        while self.is_running:
            await self._check_emergency_requests()
            await asyncio.sleep(self.EMERGENCY_WATCH_SECONDS)

    async def _check_emergency_requests(self) -> None:
        """
        Alerts when a stop, close-all or resume request isn't being carried
        out: the trading engine -- the only process that can -- hasn't picked
        it up, or it has been running far too long (see
        emergency_events.request_problem). Once, then a reminder every
        EMERGENCY_REMIND_SECONDS, and a note once it's moving again.
        """
        try:
            async with AsyncSessionLocal() as session:
                events = await emergency_events.open_events(session)
        except Exception as e:
            logger.error(f"Couldn't check emergency requests: {e}")
            return
        now, tick = utcnow(), time.monotonic()
        flagged = set()
        for event in events:
            found = emergency_events.request_problem(event, now)
            if found is None:
                continue
            kind, message = found
            flagged.add(event["id"])
            previous = self._emergency_alerts.get(event["id"])
            if previous is None or previous[0] != kind or tick - previous[1] >= self.EMERGENCY_REMIND_SECONDS:
                self._emergency_alerts[event["id"]] = (kind, tick)
                logger.critical(f"[EMERGENCY WATCH] {message}")
                await send_alert(
                    "Emergency request not picked up" if kind == "unacknowledged" else "Emergency request stuck",
                    message,
                )
        for event_id in [i for i in self._emergency_alerts if i not in flagged]:
            del self._emergency_alerts[event_id]
            logger.warning(f"[EMERGENCY WATCH] Emergency request #{event_id} has been picked up or finished.")
            await send_alert(f"Emergency request #{event_id} moving again",
                             f"Emergency request #{event_id} has now been picked up or finished.")

    # How often to check whether a scheduled anomaly scan is due. The scan
    # interval itself is dashboard-configurable (system_settings), so it's
    # re-read every tick and a change applies without a restart.
    ANOMALY_SCAN_POLL_SECONDS = 20
    # The first scan waits this long after the monitor starts: started
    # together (a deploy, a reboot), the trading engine hasn't written its
    # first heartbeat or live price yet, and a scan straight away reported it
    # "not running" with "stale" prices -- critical, and gone a scan later.
    ANOMALY_SCAN_STARTUP_DELAY_SECONDS = 90

    async def _anomaly_scan_loop(self):
        """
        Runs the anomaly scanner (monitoring/anomaly_scanner.py) whenever the
        configured interval has passed since the last scan -- scheduled or
        manual, so a manual scan from the dashboard also pushes the next
        scheduled one back. Separate task from the 5s check loop so a slow
        scan never delays the drawdown kill switch.
        """
        await asyncio.sleep(self.ANOMALY_SCAN_STARTUP_DELAY_SECONDS)
        while self.is_running:
            try:
                async with AsyncSessionLocal() as session:
                    due = await anomaly_scanner.is_due(session)
                if due:
                    await anomaly_scanner.run_scan("scheduled", self._rest_client)
            except Exception as e:
                logger.error(f"Scheduled anomaly scan failed: {e}")
            await asyncio.sleep(self.ANOMALY_SCAN_POLL_SECONDS)

    async def run(self):
        """Main loop executing periodic systemic checks."""
        instance_id = await claim_singleton("monitor_loop")
        self.is_running = True
        logger.info("Starting System Monitor Loop...")
        self._loops.start("alerts", run_alert_worker)    # alerts go out in the background
        self._loops.start("heartbeat", lambda: heartbeat_loop(
            "monitor_loop", instance_id, lambda: self.is_running, on_lost=self._on_lock_lost,
        ))
        self._loops.start("anomaly_scan", self._anomaly_scan_loop)
        self._loops.start("emergency_watch", self._emergency_watch_loop)
        self._loops.start("margin_watch", self._margin_watch_loop)
        self._loops.start("market_data_watch", self._market_data_watch_loop)
        if self._healthcheck.enabled:
            self._loops.start("healthcheck", self._ping_healthcheck)
        self._loops.start("watch_engine", lambda: watch_heartbeat(
            "trading_engine", lambda: self.is_running,
            consequence="No signals are traded, missing take-profits aren't re-armed and fills aren't reconciled "
                        "until it's running again. Orders already on Binance still work.",
        ))

        while self.is_running:
            await asyncio.gather(
                self._check_global_drawdown(),
                self._check_stale_orders(),
            )
            await asyncio.sleep(settings.MONITOR_LOOP_INTERVAL_SECONDS)

    async def _on_lock_lost(self):
        """Another monitor took the lock over -- exit instead of running two."""
        logger.critical("[LOCK LOST] Another monitor loop took over -- this instance exits.")
        self.stop()
        await flush_alerts(5)                   # its "lock taken over" alert goes out first
        os._exit(3)

    def stop(self):
        """Gracefully halts the monitor loop."""
        logger.info("Stopping System Monitor Loop...")
        self.is_running = False


if __name__ == "__main__":
    try:
        require_alerts_in_live_mode()
        check_env_limits(settings)
    except ConfigurationError as e:
        logger.critical(f"Not starting: {e}")
        raise SystemExit(2)
    enable_dashboard_notifications()
    monitor = SystemMonitor()
    try:
        asyncio.run(monitor.run())
    except KeyboardInterrupt:
        monitor.stop()
        logger.info("Monitor loop shutdown cleanly.")
