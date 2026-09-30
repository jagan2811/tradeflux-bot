"""One bot per coin: unique index on bots.symbol

Revision ID: b8d1f4a7c2e5
Revises: a3c6e9f1d2b4
Create Date: 2026-09-30 00:00:00.000000
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


revision: str = 'b8d1f4a7c2e5'
down_revision: Union[str, None] = 'a3c6e9f1d2b4'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # Binance nets a coin's trades into one position (one-way mode), and the
    # engine tracks positions per (bot, coin) -- two bots on one coin would
    # fight over the same exchange position. The API already refuses a
    # second bot; this closes the race between two simultaneous requests.
    #
    # An old seed migration (d4a9e6c2f8b3) created several bots on the same
    # coin, so a database built from scratch has duplicates: extra bots that
    # never traded are removed (the lowest id per coin stays). Duplicates
    # with trade history are never deleted -- the upgrade stops instead.
    conn = op.get_bind()
    duplicates = conn.execute(sa.text(
        "SELECT symbol, array_agg(id ORDER BY id) FROM bots GROUP BY symbol HAVING count(*) > 1"
    )).fetchall()
    for symbol, ids in duplicates:
        extra = list(ids[1:])
        traded = conn.execute(sa.text(
            "SELECT EXISTS (SELECT 1 FROM positions WHERE bot_id = ANY(:ids)) "
            "OR EXISTS (SELECT 1 FROM order_executions WHERE bot_id = ANY(:ids))"
        ), {"ids": extra}).scalar()
        if traded:
            raise RuntimeError(
                f"Bots {ids} all trade {symbol}. Delete all but one of them from the dashboard, then run the upgrade again."
            )
        for table in ("bot_configs", "bot_status", "engine_bots"):
            conn.execute(sa.text(f"DELETE FROM {table} WHERE bot_id = ANY(:ids)"), {"ids": extra})
        conn.execute(sa.text("DELETE FROM bots WHERE id = ANY(:ids)"), {"ids": extra})
    op.create_index('ux_bots_symbol', 'bots', ['symbol'], unique=True)


def downgrade() -> None:
    op.drop_index('ux_bots_symbol', table_name='bots')
