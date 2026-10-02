"""
Clears the bot's local order/position/funding history to match a Binance
demo "Reset Account" or "Reset Asset" action. Resetting on Binance wipes
balances, positions, and orders on the exchange side only -- it never
touches this bot's own database, so afterward the DB would keep describing
positions/orders that no longer exist on the exchange (a permanent,
unrecoverable ledger mismatch) unless it's cleared too.

What it never does (N2 in SAFETY_AUDIT_2026-10-02_REVISED.md):
  - run on a real (mainnet) account -- there is no balance reset there,
    and a real account's history is never cleared;
  - delete anything outright: every cleared row is copied to
    ledger_archive first;
  - move today's loss baseline unless the balance itself was reset
    (balance_was_reset). It used to delete the baseline, so after hitting
    the daily loss limit, closing everything and resetting, the limit
    could be spent a second time the same day.

Safety, in order:
  0. Refuses on a mainnet account (wipe_refusal).
  1. Refuses to run unless the emergency stop is already ACTIVE (the
     dashboard's "Close all positions", or POST /api/emergency/close-all
     first) -- close-all closes every open position and cancels what's
     left, and while the stop is active no new entry can be submitted
     (OrderManager checks the flag right before sending), so nothing can
     race this reset by placing a new order mid-wipe.
  2. In live mode, double-checks directly against Binance that the
     account genuinely has no open positions or orders before touching
     the DB -- refuses to proceed otherwise, since that would mean the
     wipe is describing a state that doesn't match reality.
  3. Prints exactly what will be deleted and requires a typed
     confirmation before doing anything irreversible.

Leaves the kill switch ACTIVE when done -- reset it from the dashboard
once you're ready to resume trading on the freshly-reset account.

The functions below (wipe_refusal, kill_switch_is_active,
check_exchange_clear, get_table_counts, archive_and_clear_ledger,
rebase_after_balance_reset) are also imported directly by
apps/api/api_server.py's /api/system/reset-account-* endpoints, which
give the dashboard's "Reset Account" button the same guided flow this
CLI's main() walks through by hand -- one implementation of the actual
safety logic, two ways to drive it.

Usage (run as a module, not as a file path -- otherwise `core`/`database`
etc. aren't importable, since only scripts/ itself lands on sys.path):
    python -m scripts.reset_local_state_after_exchange_reset
"""
import asyncio
import sys
import time
from typing import Dict, Optional, Tuple

from sqlalchemy import text

from core.config.settings import settings
from core.logging import setup_logger
from database.connection import AsyncSessionLocal

logger = setup_logger("ResetLocalState")

# Archived to ledger_archive, then cleared. daily_equity_snapshots is not
# among them: today's loss baseline only moves after a real balance reset.
TABLES_TO_CLEAR = ("order_executions", "positions", "funding_fee_events")


def wipe_refusal() -> Optional[str]:
    """Why Reset Account can't run in this configuration, or None."""
    if settings.TRADING_MODE == "live" and not settings.BINANCE_TESTNET:
        return ("Reset Account is for the Binance demo account only. This is a real account: there's no "
                "balance reset, and its trade history is never cleared.")
    return None


async def kill_switch_is_active() -> bool:
    async with AsyncSessionLocal() as session:
        result = await session.execute(text("SELECT value FROM system_flags WHERE key = 'kill_switch_active'"))
        row = result.fetchone()
        return bool(row and row[0])


async def check_exchange_clear() -> Tuple[bool, int, int]:
    """
    Best-effort sanity check against the real account. Only meaningful in
    live mode -- paper mode has no real exchange state to check against,
    the DB *is* the exchange state, so it always reports clear.

    Returns (is_clear, open_position_count, open_order_count) -- never
    raises or exits, so callers (CLI or API) decide what to do with a
    "not clear" result.
    """
    if settings.TRADING_MODE != "live":
        return True, 0, 0

    from execution.brokers.binance_rest import BinanceRestClient

    client = BinanceRestClient()
    await client.start()
    try:
        positions = await client.get_positions()
        open_positions = [p for p in positions if float(p.get("positionAmt", 0) or 0) != 0]
        open_orders = await client.get_open_orders()
        return (not open_positions and not open_orders), len(open_positions), len(open_orders)
    finally:
        await client.stop()


async def last_local_activity():
    """When the local ledger last recorded an order update, or None if it's
    empty -- the reference point for "has the balance been reset since?"."""
    async with AsyncSessionLocal() as session:
        return (await session.execute(text("SELECT MAX(updated_at) FROM order_executions"))).scalar()


async def ledger_start():
    """Where the current ledger's history starts, for "reset since?": its
    last order update, or else the last Reset Account wipe (None if neither)."""
    last = await last_local_activity()
    if last is not None:
        return last
    from core.time_utils import utcfromtimestamp
    async with AsyncSessionLocal() as session:
        wiped_at = (await session.execute(text(
            "SELECT value FROM system_settings WHERE key = 'ledger_reset_at'"
        ))).scalar()
    return utcfromtimestamp(float(wiped_at)) if wiped_at else None


async def balance_was_reset(since) -> bool:
    """
    Whether the account balance itself was reset after `since`, so today's
    loss baseline may start over. Paper mode: yes -- the local ledger is the
    balance, so clearing it is the reset. Binance demo: only when Binance
    recorded a balance reset (TRANSFER income) after `since`. A real
    account: never.
    """
    if settings.TRADING_MODE != "live":
        return True
    if not settings.BINANCE_TESTNET or since is None:
        return False
    return bool((await exchange_balance_state(since))["reset_detected"])


async def rebase_after_balance_reset(since) -> Optional[float]:
    """
    Sets today's loss baseline to the current equity -- only while the local
    ledger is empty and the balance was reset after `since`
    (balance_was_reset). Returns the new baseline, or None when it was left
    alone. Clearing history alone never moves it: re-basing after real
    losses would let the daily loss limit be spent twice in one day.
    """
    if not await balance_was_reset(since):
        return None
    from database.repository import TradingRepository

    async with AsyncSessionLocal() as session:
        has_history = (await session.execute(text(
            "SELECT EXISTS (SELECT 1 FROM positions) OR EXISTS (SELECT 1 FROM order_executions)"
        ))).scalar()
        if has_history:
            return None
        client = None
        if settings.TRADING_MODE == "live":
            from execution.brokers.binance_rest import BinanceRestClient
            client = BinanceRestClient()
            await client.start()
        try:
            repo = TradingRepository(session)
            equity = await repo.get_risk_equity(client, settings.INITIAL_PAPER_BALANCE)
            await repo.reset_daily_baseline(equity)
            # The reset balance is a fresh start for the drawdown-from-peak
            # limit too: measured against the old peak, it could look like a
            # breach at once.
            from risk import peak_drawdown
            await peak_drawdown.reset(session, equity)
        finally:
            if client is not None:
                await client.stop()
    return equity


async def exchange_balance_state(since=None) -> Dict:
    """
    What the exchange balance looks like now, and whether it was reset after
    `since`. Checking for no open positions/orders alone isn't enough: the
    emergency stop already guarantees that, so the wipe could run before the
    balance was ever reset on Binance -- confirmed live, which left today's
    drawdown baseline at the pre-reset balance. Binance records a demo/testnet
    balance reset as TRANSFER income, so a TRANSFER after the last local
    order is the signal. Live mode only; paper mode returns Nones.
    """
    empty = {"balances": {}, "equity_usd": None, "reset_detected": None, "last_transfer_at": None}
    if settings.TRADING_MODE != "live":
        return empty

    from core.time_utils import to_epoch_ms, utcfromtimestamp
    from execution.brokers.binance_rest import BinanceRestClient

    client = BinanceRestClient()
    await client.start()
    try:
        account = await client._request("GET", "/fapi/v2/account", {}, retryable=True)
        balances = {
            a["asset"]: float(a["walletBalance"])
            for a in account.get("assets", []) if float(a.get("walletBalance") or 0) != 0
        }
        equity = await client.get_total_margin_balance_usd()
        transfers = await client.get_income_history(
            income_type="TRANSFER", start_time_ms=to_epoch_ms(since) if since else None, limit=100,
        )
        last_ms = max((int(t["time"]) for t in transfers), default=None)
        return {
            "balances": balances,
            "equity_usd": equity,
            "reset_detected": bool(transfers) if since else None,
            "last_transfer_at": utcfromtimestamp(last_ms / 1000).isoformat() + "Z" if last_ms else None,
        }
    finally:
        await client.stop()


async def get_table_counts() -> Dict[str, int]:
    async with AsyncSessionLocal() as session:
        counts = {}
        for table in TABLES_TO_CLEAR:
            result = await session.execute(text(f"SELECT COUNT(*) FROM {table}"))
            counts[table] = result.scalar()
        return counts


async def archive_and_clear_ledger() -> None:
    """Copies every row of TABLES_TO_CLEAR to ledger_archive, then clears
    them -- one transaction, so nothing is cleared without its copy."""
    from core.time_utils import utcnow

    now = utcnow()
    async with AsyncSessionLocal() as session:
        for table in TABLES_TO_CLEAR:
            await session.execute(text(f"""
                INSERT INTO ledger_archive (archived_at, source_table, row)
                SELECT :now, '{table}', to_jsonb(t) FROM {table} t
            """), {"now": now})
            await session.execute(text(f"DELETE FROM {table}"))
        # Marks where the fresh ledger starts, so the funding poller doesn't
        # re-import the old account's funding history into the emptied table
        # (see TradingRepository.get_funding_poll_start).
        await session.execute(text("""
            INSERT INTO system_settings (key, value) VALUES ('ledger_reset_at', :now)
            ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value
        """), {"now": time.time()})
        await session.commit()
    logger.critical(
        "Local order/position/funding history archived and cleared to match an exchange reset. "
        "Kill switch is still ACTIVE -- reset it from the dashboard when ready to resume trading."
    )


async def main() -> None:
    refusal = wipe_refusal()
    if refusal:
        print(f"Refusing to run: {refusal}")
        sys.exit(1)

    if not await kill_switch_is_active():
        print(
            "Refusing to run: the emergency kill switch is not active.\n"
            "Trip EMERGENCY STOP from the dashboard first (or POST /api/emergency-stop) --\n"
            "it cancels every open order and flattens every open position, and blocks any\n"
            "new order from being submitted while active, so nothing can race this reset."
        )
        sys.exit(1)

    print("Checking the account is actually clear on the exchange...")
    is_clear, open_positions, open_orders = await check_exchange_clear()
    if not is_clear:
        print(
            f"Binance still reports {open_positions} open position(s) and "
            f"{open_orders} open order(s) -- reset (or manually clear) those "
            f"on Binance before running this."
        )
        sys.exit(1)

    counts = await get_table_counts()
    print("\nAbout to clear local history to match the exchange reset (a copy is kept in ledger_archive):")
    for table in TABLES_TO_CLEAR:
        print(f"  {table}: {counts[table]} row(s)")
    print("bot_configs (leverage/SL/TP/investment settings) and watchlist_symbols are left untouched.")
    confirm = input("\nType 'reset' to proceed: ").strip()
    if confirm != "reset":
        print("Aborted -- no changes made.")
        return

    since = await ledger_start()
    await archive_and_clear_ledger()
    baseline = await rebase_after_balance_reset(since)
    print("\nDone." + (f" Today's loss baseline set to the reset balance, ${baseline:,.2f}." if baseline is not None
                       else " Today's loss baseline is unchanged: no balance reset was found."))
    print("Kill switch left ACTIVE -- reset it from the dashboard when ready to resume trading.")


if __name__ == "__main__":
    asyncio.run(main())
