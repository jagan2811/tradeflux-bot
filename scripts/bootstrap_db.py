"""
Bootstraps the database: runs every Alembic migration, then idempotently
seeds the default rows the app expects on first boot (the kill-switch
flag and one bot_status row per configured bot).

Replaces the old create_table.py, which created bot_configs/system_flags/
bot_status with raw SQL *outside* of Alembic — a second, uncoordinated
schema-provisioning path that could drift from the migrations or simply
not exist if only `alembic upgrade head` was ever run. Alembic is now the
only thing that creates tables; this script only seeds data into them.

Usage (run as a module, not as a file path -- otherwise `database` etc.
aren't importable, since only scripts/ itself lands on sys.path):
    python -m scripts.bootstrap_db
"""
import asyncio
import subprocess
import sys

from sqlalchemy import text

from database.connection import AsyncSessionLocal
from core.logging import setup_logger

logger = setup_logger("Bootstrap")


def run_migrations() -> None:
    # Shelled out to the `alembic` CLI rather than calling
    # alembic.command.upgrade() in-process: database/migrations/env.py
    # itself calls asyncio.run() internally, which raises
    # "cannot be called from a running event loop" if invoked from code
    # that is already inside one (as this script's own async seeding step
    # is) — a plain subprocess sidesteps that entirely and behaves
    # identically to a user running `alembic upgrade head` by hand.
    result = subprocess.run([sys.executable, "-m", "alembic", "upgrade", "head"])
    if result.returncode != 0:
        raise RuntimeError(f"alembic upgrade head failed with exit code {result.returncode}")


async def seed_defaults() -> None:
    async with AsyncSessionLocal() as session:
        await session.execute(text("""
            INSERT INTO system_flags (key, value)
            VALUES ('kill_switch_active', FALSE)
            ON CONFLICT (key) DO NOTHING
        """))
        await session.execute(text("""
            INSERT INTO system_settings (key, value)
            VALUES ('min_signal_confidence', 0.80)
            ON CONFLICT (key) DO NOTHING
        """))
        # bots is seeded by the add_bots_table migration (and grows from
        # there via the dashboard's Create Bot screen), so read the known
        # bot ids from it directly rather than a hardcoded range here.
        bot_ids = (await session.execute(text("SELECT id FROM bots"))).scalars().all()
        for bot_id in bot_ids:
            await session.execute(text("""
                INSERT INTO bot_status (bot_id, status, updated_at)
                VALUES (:bot_id, 'Running', NOW())
                ON CONFLICT (bot_id) DO NOTHING
            """), {"bot_id": bot_id})
        await session.commit()


async def main() -> None:
    logger.info("Running Alembic migrations (alembic upgrade head)...")
    run_migrations()
    logger.info("Seeding default rows (system_flags, system_settings, bot_status)...")
    await seed_defaults()
    logger.info("Database bootstrap complete.")


if __name__ == "__main__":
    asyncio.run(main())
