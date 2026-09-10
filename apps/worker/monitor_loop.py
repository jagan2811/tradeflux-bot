import asyncio
from datetime import date

from sqlalchemy import text

from core.logging import setup_logger, enable_dashboard_notifications
from core.config.settings import settings
from core.singleton_lock import claim_singleton, heartbeat_loop
from database.connection import AsyncSessionLocal
from database.repository import TradingRepository
from database.models.daily_equity import DailyEquitySnapshot

logger = setup_logger("MonitorLoop")


class SystemMonitor:
    """
    Independent watchdog process for periodic systemic checks: a real,
    DB-driven daily-drawdown kill switch (replacing the old hardcoded mock
    balances) and a staleness check on orders that should have already
    been resolved by the trading engine's own reconciliation loop.

    Deliberately does NOT hold its own broker connection. The DB
    (order_executions + positions) is the authoritative ledger for both
    paper and live trading, so this process can watch — and, if needed,
    trip the shared kill switch flag — even if the trading engine process
    itself is hung or has crashed. Equity is derived from realized PnL
    (positions.realized_pnl), total commission paid, and unrealized PnL
    marked against the latest saved candle close per symbol — all data
    this process can read independently, without talking to a broker.
    """

    def __init__(self):
        self.is_running = False

    async def _get_equity(self, session) -> float:
        # use_live_prices=True: mark against the latest WS tick
        # (trading_engine.py writes to live_prices on every tick, throttled)
        # rather than the last 1-minute candle close -- crypto can move
        # meaningfully within a single candle, and this number specifically
        # feeds the drawdown kill switch, so it should be as fresh as
        # possible. Falls back to the candle close per-symbol if a symbol
        # has no live_prices row yet or it's gone stale (see get_live_price).
        repo = TradingRepository(session)
        return await repo.get_current_equity(settings.INITIAL_PAPER_BALANCE, use_live_prices=True)

    @staticmethod
    async def _get_or_create_daily_baseline(session, current_equity: float) -> float:
        today = date.today()
        snapshot = await session.get(DailyEquitySnapshot, today)
        if snapshot is None:
            snapshot = DailyEquitySnapshot(trading_day=today, starting_equity=current_equity)
            session.add(snapshot)
            await session.commit()
            logger.info(f"Recorded new daily equity baseline: ${current_equity:,.2f}")
            return current_equity
        return snapshot.starting_equity

    @staticmethod
    async def _set_kill_switch_flag(session, active: bool):
        """Writes to the same system_flags table used by api_server.py."""
        await session.execute(text("""
            INSERT INTO system_flags (key, value)
            VALUES ('kill_switch_active', :val)
            ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value
        """), {"val": active})
        await session.commit()

    async def _check_global_drawdown(self):
        """
        Computes real equity from the DB and compares it against today's
        recorded starting baseline. Trips the shared kill switch flag on
        breach — the trading engine's _poll_kill_switch_flag() picks this
        up within 5s and calls kill_switch.trigger_emergency_stop(), which
        now also flattens open positions (see risk/kill_switch.py).
        """
        try:
            async with AsyncSessionLocal() as session:
                current_equity = await self._get_equity(session)
                baseline = await self._get_or_create_daily_baseline(session, current_equity)

                if baseline <= 0:
                    return

                drawdown_pct = (baseline - current_equity) / baseline
                if drawdown_pct >= settings.MAX_DAILY_DRAWDOWN_PCT:
                    logger.critical(
                        f"Daily drawdown breached: {drawdown_pct * 100:.2f}% "
                        f"(baseline=${baseline:,.2f}, current=${current_equity:,.2f}). Activating kill switch!"
                    )
                    await self._set_kill_switch_flag(session, active=True)
                else:
                    logger.debug(
                        f"Drawdown check OK: {drawdown_pct * 100:.2f}% "
                        f"(limit {settings.MAX_DAILY_DRAWDOWN_PCT * 100:.0f}%, equity=${current_equity:,.2f})"
                    )
        except Exception as e:
            logger.error(f"Error checking global drawdown: {e}")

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

    async def run(self):
        """Main loop executing periodic systemic checks."""
        instance_id = await claim_singleton("monitor_loop")
        self.is_running = True
        logger.info("Starting System Monitor Loop...")
        asyncio.create_task(heartbeat_loop("monitor_loop", instance_id, lambda: self.is_running))

        while self.is_running:
            await asyncio.gather(
                self._check_global_drawdown(),
                self._check_stale_orders(),
            )
            await asyncio.sleep(settings.MONITOR_LOOP_INTERVAL_SECONDS)

    def stop(self):
        """Gracefully halts the monitor loop."""
        logger.info("Stopping System Monitor Loop...")
        self.is_running = False


if __name__ == "__main__":
    enable_dashboard_notifications()
    monitor = SystemMonitor()
    try:
        asyncio.run(monitor.run())
    except KeyboardInterrupt:
        monitor.stop()
        logger.info("Monitor loop shutdown cleanly.")
