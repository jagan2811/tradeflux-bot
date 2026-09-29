"""Add untracked_positions (positions Binance holds that the bot has no record of)

Revision ID: f7b2d4e8a6c3
Revises: e5a1c7d9b3f2
Create Date: 2026-09-30 00:00:00.000000
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


revision: str = 'f7b2d4e8a6c3'
down_revision: Union[str, None] = 'e5a1c7d9b3f2'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        'untracked_positions',
        sa.Column('symbol', sa.String(30), primary_key=True),
        sa.Column('quantity', sa.Float(), nullable=False),
        sa.Column('entry_price', sa.Float(), nullable=True),
        sa.Column('first_seen_at', sa.DateTime(), nullable=False),
        sa.Column('last_seen_at', sa.DateTime(), nullable=False),
        sa.Column('close_requested', sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column('close_error', sa.String(255), nullable=True),
    )


def downgrade() -> None:
    op.drop_table('untracked_positions')
