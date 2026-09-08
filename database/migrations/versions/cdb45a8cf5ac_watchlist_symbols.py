"""Add watchlist_symbols table

User-added ticker symbols beyond the built-in watchlist — see
database/models/watchlist.py.

Revision ID: cdb45a8cf5ac
Revises: e12d2debe1c6
Create Date: 2026-09-09 01:30:00.000000
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


revision: str = 'cdb45a8cf5ac'
down_revision: Union[str, None] = 'e12d2debe1c6'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        'watchlist_symbols',
        sa.Column('symbol', sa.String(length=20), nullable=False),
        sa.Column('added_at', sa.DateTime(), nullable=True),
        sa.PrimaryKeyConstraint('symbol'),
    )


def downgrade() -> None:
    op.drop_table('watchlist_symbols')
