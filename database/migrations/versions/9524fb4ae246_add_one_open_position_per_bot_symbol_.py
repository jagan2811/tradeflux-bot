"""Add one-OPEN-position-per-(bot_id,symbol) unique index

Revision ID: 9524fb4ae246
Revises: 38edfc7d15f6
Create Date: 2026-09-22 00:00:00.000000

Enforces at the DB level an invariant that was previously only enforced
in-process (PositionStore + the per-(bot_id, symbol) lock in
execution/oms/locks.py) -- see database/models/position.py's own
docstring, which explicitly flagged this as "enforced in code... not by
a DB constraint." That in-process enforcement is correct for the single,
singleton-locked engine process this app runs today, but has no backstop
if it's ever bypassed (a second engine instance started before the
singleton lock's staleness window expires, or a direct DB write from a
manual repair script). A partial unique index turns a silent double-open
into a loud constraint violation instead -- cheap insurance, not a
behavior change for the normal path (verified no existing duplicate
OPEN rows before writing this migration).
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


revision: str = '9524fb4ae246'
down_revision: Union[str, None] = '38edfc7d15f6'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_index(
        'ux_positions_one_open_per_bot_symbol', 'positions', ['bot_id', 'symbol'],
        unique=True, postgresql_where=sa.text("status = 'OPEN'"),
    )


def downgrade() -> None:
    op.drop_index('ux_positions_one_open_per_bot_symbol', table_name='positions')
