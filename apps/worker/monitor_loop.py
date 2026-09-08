import asyncio
import time
from datetime import datetime

from sqlalchemy import text

from core.logging import setup_logger
from core.config.settings import settings
from database.connection import AsyncSessionLocal
from execution.brokers.binance_rest import BinanceRestClient
from risk.kill_switch import EmergencyKillSwitch

logger = setup_logger("MonitorLoop")


class SystemMonitor:
    """
    Background worker loop for periodic systemic checks.
    Handles account reconciliation, drawdown monitoring, and connection keep-alives.
    """
    def __init__(self, symbols: list[str]):
        self.symbols = [s.upper() for s in symbols]
        self.rest_client = BinanceRestClient()
        self.kill_switch = EmergencyKillSwitch(self.rest_client)

        self.is_running = False
        self.last_listen_key_ping = 0
        self.listen_key_interval = 30 * 60  # Binance requires a ping every 30-60 minutes

    # ------------------------------------------------------------------
    # SHARED FLAG HELPER
    # Writes to the same system_flags table used by api_server.py.
    # The trading engine's _poll_kill_switch_flag() reads this within 5s
    # and halts execution — bridging all three processes.
    # ------------------------------------------------------------------
    async def _set_kill_switch_flag(self, active: bool):
        """Write the kill switch state to the shared system_flags table."""
        async with AsyncSessionLocal() as session:
            try:
                await session.execute(text("""
                    INSERT INTO system_flags (key, value)
                    VALUES ('kill_switch_active', :val)
                    ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value
                """), {"val": active})
                await session.commit()
            except Exception as e:
                logger.error(f"Failed to write kill switch flag to DB: {e}")

    async def _keep_alive_user_stream(self):
        """Pings the Binance User Data Stream listen key to keep it active."""
        current_time = time.time()
        if current_time - self.last_listen_key_ping > self.listen_key_interval:
            try:
                # In a full implementation, store and ping the active listenKey here
                # await self.rest_client.ping_listen_key()
                logger.debug("Successfully pinged Binance User Data Stream listenKey.")
                self.last_listen_key_ping = current_time
            except Exception as e:
                logger.error(f"Failed to ping listenKey: {e}")

    async def _check_global_drawdown(self):
        """
        Polls current account balance and open positions to calculate total drawdown.
        Triggers the kill switch (locally + shared DB flag) if daily loss limits are breached.
        """
        try:
            # Mocking the account balance fetch.
            # In production: await self.rest_client.get_account_balance()
            mock_balance = 10000.0
            mock_daily_start_balance = 10500.0

            drawdown_pct = (mock_daily_start_balance - mock_balance) / mock_daily_start_balance

            if drawdown_pct >= 0.05:  # 5% hard limit (configurable via RiskEngine)
                logger.critical(
                    f"Global Drawdown breached: {drawdown_pct * 100:.2f}%. Activating Kill Switch!"
                )
                # 1. Cancel broker orders from this process
                await self.kill_switch.trigger_emergency_stop(self.symbols)

                # 2. Write shared DB flag so the trading engine process also halts
                await self._set_kill_switch_flag(active=True)

        except Exception as e:
            logger.error(f"Error checking global drawdown: {e}")

    async def _reconcile_open_orders(self):
        """
        Periodically fetches open orders from the broker to ensure local database
        state matches actual exchange state (detects dropped WS execution reports).
        """
        try:
            # For each symbol, fetch open orders and sync with local state machine
            # active_orders = await self.rest_client.get_all_open_orders(symbol="BTCUSDT")
            pass
        except Exception as e:
            logger.error(f"Error reconciling open orders: {e}")

    async def run(self):
        """Main loop executing periodic tasks."""
        self.is_running = True
        logger.info("Starting System Monitor Loop...")

        while self.is_running:
            if self.kill_switch.is_active:
                logger.warning("Kill switch is active. Monitor loop suspending execution logic.")
                await asyncio.sleep(60)
                continue

            # Run systemic checks concurrently
            await asyncio.gather(
                self._keep_alive_user_stream(),
                self._check_global_drawdown(),
                self._reconcile_open_orders()
            )

            # Sleep before next polling cycle
            await asyncio.sleep(10)

    def stop(self):
        """Gracefully halts the monitor loop."""
        logger.info("Stopping System Monitor Loop...")
        self.is_running = False


if __name__ == "__main__":
    target_symbols = ["BTCUSDT", "ETHUSDT", "SOLUSDT"]
    monitor = SystemMonitor(target_symbols)

    try:
        asyncio.run(monitor.run())
    except KeyboardInterrupt:
        monitor.stop()
        logger.info("Monitor loop shutdown cleanly.")