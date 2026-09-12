import pytest
import pytest_asyncio
from sqlalchemy import text

from database.connection import engine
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
    Guarantees no row tagged with TEST_BOT_ID survives a test run, even on
    failure — this test suite runs against the same Postgres instance the
    dashboard reads from (no separate test database), and code under test
    opens its own short-lived sessions internally (by design — see
    execution/oms/order_manager.py), so a transaction-rollback-per-test
    pattern can't reach those commits. Cleaning up by tag after every test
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
