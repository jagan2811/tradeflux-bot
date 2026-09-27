"""Add engine_bots (the trading engine's loaded roster)

Revision ID: b3d8f1a6c4e2
Revises: a9e4c7d2b1f8
Create Date: 2026-09-27 00:00:00.000000
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


revision: str = 'b3d8f1a6c4e2'
down_revision: Union[str, None] = 'a9e4c7d2b1f8'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        'engine_bots',
        sa.Column('bot_id', sa.Integer(), primary_key=True),
        sa.Column('symbol', sa.String(30), nullable=False),
        sa.Column('strategy_id', sa.String(50), nullable=False),
        sa.Column('instance_id', sa.String(36), nullable=False),
        sa.Column('loaded_at', sa.DateTime(), nullable=False),
        sa.Column('warmed', sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column('reported_at', sa.DateTime(), nullable=False),
    )


def downgrade() -> None:
    op.drop_table('engine_bots')
