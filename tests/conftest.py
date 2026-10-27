import asyncio
import os
import subprocess
import sys
from pathlib import Path

import pytest
import pytest_asyncio

# --- Test isolation, applied before any app module reads settings ----------
# Tests run against their own database (trading_db_test by default, or
# TEST_DB_NAME), never the one the live engine trades from: code under test
# opens its own sessions and commits for real, and an earlier run against the
# live database reconciled and wrongly EXPIRED six real bracket orders (see
# ORDER_LIFECYCLE_AUDIT.md section 1b). Environment variables win over .env in
# pydantic-settings, so these overrides reach every module that imports
# core.config.settings. The rest make sure a test can never place a real
# order, post to the alert webhook, or push notifications into the running
# dashboard.
PROJECT_ROOT = Path(__file__).resolve().parent.parent
TEST_DB_NAME = os.environ.get("TEST_DB_NAME", "trading_db_test")
os.environ["DB_NAME"] = TEST_DB_NAME
os.environ["TRADING_MODE"] = "paper"
os.environ["BINANCE_API_KEY"] = ""
os.environ["BINANCE_API_SECRET"] = ""
os.environ["ALERT_WEBHOOK_URL"] = ""
os.environ["INTERNAL_API_BASE_URL"] = "http://127.0.0.1:9"  # nothing listens on port 9
# The dashboard login gate is off for the suite; tests/test_dashboard_login.py turns it on.
os.environ["DASHBOARD_AUTH_ENABLED"] = "false"


def _live_db_name() -> str:
    """DB_NAME as the live processes see it (.env, else the settings default)."""
    env_file = PROJECT_ROOT / ".env"
    if env_file.exists():
        for line in env_file.read_text(encoding="utf-8").splitlines():
            key, _, value = line.partition("=")
            if key.strip() == "DB_NAME" and value.strip():
                return value.strip().strip("'\"")
    return "trading_db"


if TEST_DB_NAME == _live_db_name():
    raise pytest.UsageError(
        f"Refusing to run tests against '{TEST_DB_NAME}', the live trading database. "
        f"Set TEST_DB_NAME to a separate database."
    )

from sqlalchemy import text  # noqa: E402

from core.config.settings import settings  # noqa: E402
from database.connection import engine  # noqa: E402
from database.models.orm_base import Base
import database.models.market
import database.models.execution
import database.models.position
import database.models.system
import database.models.daily_equity
import database.models.bot_config
import database.models.watchlist
import database.models.live_price
import database.models.system_setting
import database.models.note
import database.models.goal_board
import database.models.bot

# Every DB-touching test uses this bot_id as its "test bot" convention
# (see test_order_manager_integration.py). Centralized here so cleanup
# and any future test fixtures agree on it.
TEST_BOT_ID = 999


async def _create_test_database_if_missing() -> None:
    import asyncpg

    conn = await asyncpg.connect(
        host=settings.DB_HOST, port=settings.DB_PORT, user=settings.DB_USER,
        password=settings.DB_PASSWORD, database="postgres",
    )
    try:
        if not await conn.fetchval("SELECT 1 FROM pg_database WHERE datname = $1", TEST_DB_NAME):
            await conn.execute(f'CREATE DATABASE "{TEST_DB_NAME}"')
    finally:
        await conn.close()


def pytest_sessionstart(session):
    """
    Creates the test database if needed and brings it to the latest schema
    with the real migrations (not create_all), so tests see the same
    constraints and partial indexes the live database has. If Postgres isn't
    reachable this does nothing and DB-dependent tests skip via db_available.
    """
    try:
        asyncio.run(_create_test_database_if_missing())
    except Exception as e:
        print(f"\n[conftest] Postgres not reachable, DB-dependent tests will skip: {e}")
        return
    result = subprocess.run(
        [sys.executable, "-m", "alembic", "upgrade", "head"],
        cwd=PROJECT_ROOT, env=os.environ.copy(), capture_output=True, text=True,
    )
    if result.returncode != 0:
        raise pytest.UsageError(f"Migrating the test database '{TEST_DB_NAME}' failed:\n{result.stderr[-2000:]}")


async def _db_reachable() -> bool:
    try:
        async with engine.connect():
            return True
    except Exception:
        return False


@pytest_asyncio.fixture(scope="session")
async def db_available():
    """
    Session-scoped guard for DB-dependent tests. Tests that need Postgres
    should `pytest.skip(...)` when this is False rather than failing —
    this test suite must stay runnable on a machine with no DB running
    (e.g. before `docker-compose up -d timescaledb`).
    """
    return await _db_reachable()


@pytest_asyncio.fixture(autouse=True)
async def _cleanup_test_bot_rows(db_available):
    """
    Guarantees no row tagged with TEST_BOT_ID survives a test, even on
    failure, so tests don't leak state into each other. Code under test opens
    its own short-lived sessions internally (by design -- see
    execution/oms/order_manager.py), so a transaction-rollback-per-test
    pattern can't reach those commits; cleaning up by tag after every test
    is what actually works. Runs unconditionally (not just for tests that
    request db_session) since a test can still write rows via its own
    session even without depending on the fixture directly.
    """
    yield
    if not db_available:
        return
    try:
        async with engine.begin() as conn:
            await conn.execute(text("DELETE FROM order_executions WHERE bot_id = :bot_id"), {"bot_id": TEST_BOT_ID})
            await conn.execute(text("DELETE FROM positions WHERE bot_id = :bot_id"), {"bot_id": TEST_BOT_ID})
            await conn.execute(text("DELETE FROM bot_configs WHERE bot_id = :bot_id"), {"bot_id": TEST_BOT_ID})
    except Exception:
        pass  # tables may not exist yet on a brand-new DB with no migrations applied


@pytest_asyncio.fixture
async def db_session(db_available):
    if not db_available:
        pytest.skip("Postgres is not reachable — skipping DB-dependent test.")

    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    from database.connection import AsyncSessionLocal
    async with AsyncSessionLocal() as session:
        yield session
