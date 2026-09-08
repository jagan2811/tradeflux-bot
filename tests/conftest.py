import pytest
import pytest_asyncio

from database.connection import engine
from database.models.orm_base import Base
import database.models.market
import database.models.execution
import database.models.position
import database.models.system
import database.models.daily_equity
import database.models.bot_config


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


@pytest_asyncio.fixture
async def db_session(db_available):
    if not db_available:
        pytest.skip("Postgres is not reachable — skipping DB-dependent test.")

    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    from database.connection import AsyncSessionLocal
    async with AsyncSessionLocal() as session:
        yield session
