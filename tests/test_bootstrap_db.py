"""
A new database starts with no bots, and a bot without a status row is
seeded Paused: the 8 Oct 2026 Tokyo server came up with 51 starter bots,
all Running, that signalled every minute and could never trade.
"""
from sqlalchemy import text

from database.migrations.versions import d4a9e6c2f8b3_add_bots_table as bots_migration
from scripts.bootstrap_db import seed_defaults

BOT_ID = 990601


def test_the_bots_migration_inserts_no_bots():
    source = open(bots_migration.__file__, encoding="utf-8").read()
    assert "bulk_insert" not in source and "INSERT INTO bots" not in source


async def test_a_bot_without_a_status_is_seeded_paused(db_session):
    await db_session.execute(text("DELETE FROM bot_status WHERE bot_id = :id"), {"id": BOT_ID})
    await db_session.execute(text("DELETE FROM bots WHERE id = :id"), {"id": BOT_ID})
    await db_session.execute(text("""
        INSERT INTO bots (id, name, symbol, strategy_id, created_at)
        VALUES (:id, 'Bootstrap test', 'ZZBOOTSTRAPUSDT', 'GOAL_HUNTER_V1', NOW())
    """), {"id": BOT_ID})
    await db_session.commit()
    try:
        await seed_defaults()
        status = (await db_session.execute(text("SELECT status FROM bot_status WHERE bot_id = :id"), {"id": BOT_ID})).scalar()
        assert status == "Paused"
    finally:
        await db_session.execute(text("DELETE FROM bot_status WHERE bot_id = :id"), {"id": BOT_ID})
        await db_session.execute(text("DELETE FROM bots WHERE id = :id"), {"id": BOT_ID})
        await db_session.commit()
