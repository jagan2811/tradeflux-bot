import asyncio
from logging.config import fileConfig

from sqlalchemy import pool
from sqlalchemy.engine import Connection
from sqlalchemy.ext.asyncio import async_engine_from_config
from alembic import context

from core.config.settings import settings
from database.models.orm_base import Base
import database.models.market      # Ensure models are loaded
import database.models.execution
import database.models.position
import database.models.system
import database.models.daily_equity
import database.models.bot_config
import database.models.watchlist
import database.models.process_heartbeat
import database.models.live_price
import database.models.system_setting
import database.models.note
import database.models.bot
import database.models.anomaly
import database.models.funding_fee
import database.models.engine_roster
import database.models.signal
import database.models.emergency
import database.models.untracked_position

config = context.config

if config.config_file_name is not None:
    fileConfig(config.config_file_name)

target_metadata = Base.metadata

# Online mode (async) uses the asyncpg driver — set it on the config so
# async_engine_from_config picks it up correctly.
config.set_main_option("sqlalchemy.url", settings.database_url)

# Offline mode runs synchronously (generates SQL to stdout / a file).
# asyncpg is an async-only driver and cannot be used in a sync context,
# so we swap the scheme to the standard psycopg2 driver for this path.
def _sync_url() -> str:
    return settings.database_url.replace(
        "postgresql+asyncpg://",
        "postgresql://",
        1,
    )


def do_run_migrations(connection: Connection) -> None:
    context.configure(connection=connection, target_metadata=target_metadata)
    with context.begin_transaction():
        context.run_migrations()


async def run_async_migrations() -> None:
    connectable = async_engine_from_config(
        config.get_section(config.config_ini_section, {}),
        prefix="sqlalchemy.",
        poolclass=pool.NullPool,
    )
    async with connectable.connect() as connection:
        await connection.run_sync(do_run_migrations)
    await connectable.dispose()


def run_migrations_online() -> None:
    asyncio.run(run_async_migrations())


if context.is_offline_mode():
    # Use the sync-compatible URL — asyncpg cannot be used here
    context.configure(
        url=_sync_url(),
        target_metadata=target_metadata,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
    )
    with context.begin_transaction():
        context.run_migrations()
else:
    run_migrations_online()