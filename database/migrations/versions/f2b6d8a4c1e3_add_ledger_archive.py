"""ledger_archive: rows Reset Account clears are kept here instead of deleted

Revision ID: f2b6d8a4c1e3
Revises: e7a3c5d9b2f4
Create Date: 2026-10-02 00:00:00.000000

Reset Account used to DELETE the order, position and funding history (and
today's loss baseline) outright. Each cleared row is now copied here first,
as JSON, so the history survives and the archive needs no change when those
tables gain a column. See scripts/reset_local_state_after_exchange_reset.py.
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB


revision: str = 'f2b6d8a4c1e3'
down_revision: Union[str, None] = 'e7a3c5d9b2f4'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        'ledger_archive',
        sa.Column('id', sa.BigInteger, primary_key=True, autoincrement=True),
        sa.Column('archived_at', sa.DateTime, nullable=False),
        sa.Column('source_table', sa.String(50), nullable=False),
        sa.Column('row', JSONB, nullable=False),
    )
    op.create_index('ix_ledger_archive_archived_at', 'ledger_archive', ['archived_at'])


def downgrade() -> None:
    op.drop_index('ix_ledger_archive_archived_at', table_name='ledger_archive')
    op.drop_table('ledger_archive')
