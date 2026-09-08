import asyncio
from sqlalchemy import text
from database.connection import AsyncSessionLocal


async def create_tables():
    async with AsyncSessionLocal() as session:

        # --- Existing: bot configuration per bot ---
        await session.execute(text("""
            CREATE TABLE IF NOT EXISTS bot_configs (
                bot_id SERIAL PRIMARY KEY,
                investment_amount FLOAT DEFAULT 10000.0,
                grid_lower FLOAT DEFAULT 25000.0,
                grid_upper FLOAT DEFAULT 45000.0,
                grids INTEGER DEFAULT 20,
                stop_loss_pct FLOAT DEFAULT 5.0,
                take_profit_pct FLOAT DEFAULT 10.0,
                auto_compound BOOLEAN DEFAULT TRUE
            );
        """))

        # --- New: shared kill switch flag (API server ↔ trading engine) ---
        await session.execute(text("""
            CREATE TABLE IF NOT EXISTS system_flags (
                key   VARCHAR(50) PRIMARY KEY,
                value BOOLEAN NOT NULL DEFAULT FALSE
            );
        """))
        # Seed the kill switch row so the engine can always read it
        await session.execute(text("""
            INSERT INTO system_flags (key, value)
            VALUES ('kill_switch_active', FALSE)
            ON CONFLICT (key) DO NOTHING;
        """))

        # --- New: per-bot desired state (API server ↔ trading engine) ---
        await session.execute(text("""
            CREATE TABLE IF NOT EXISTS bot_status (
                bot_id     INTEGER PRIMARY KEY,
                status     VARCHAR(10) NOT NULL DEFAULT 'Running',
                updated_at TIMESTAMP NOT NULL DEFAULT NOW()
            );
        """))
        # Seed one row per bot so the engine always has a status to read
        for bot_id in [1, 2, 3, 4]:
            await session.execute(text("""
                INSERT INTO bot_status (bot_id, status, updated_at)
                VALUES (:bot_id, 'Running', NOW())
                ON CONFLICT (bot_id) DO NOTHING;
            """), {"bot_id": bot_id})

        await session.commit()
        print("✅ All tables created / verified successfully.")


if __name__ == "__main__":
    asyncio.run(create_tables())