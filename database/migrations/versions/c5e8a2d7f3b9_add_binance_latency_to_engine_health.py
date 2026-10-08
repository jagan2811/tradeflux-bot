"""Add engine_health.binance_latency_ms (bot-to-Binance round trip for the dashboard)

Revision ID: c5e8a2d7f3b9
Revises: f2b6d8a4c1e3
Create Date: 2026-10-08 00:00:00.000000
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


revision: str = 'c5e8a2d7f3b9'
down_revision: Union[str, None] = 'f2b6d8a4c1e3'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column('engine_health', sa.Column('binance_latency_ms', sa.Float(), nullable=True))


def downgrade() -> None:
    op.drop_column('engine_health', 'binance_latency_ms')
