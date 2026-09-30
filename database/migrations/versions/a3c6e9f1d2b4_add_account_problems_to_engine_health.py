"""Add engine_health.account_problems (Binance account settings the bot can't trade with)

Revision ID: a3c6e9f1d2b4
Revises: f7b2d4e8a6c3
Create Date: 2026-09-30 00:00:00.000000
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql


revision: str = 'a3c6e9f1d2b4'
down_revision: Union[str, None] = 'f7b2d4e8a6c3'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column('engine_health', sa.Column(
        'account_problems', postgresql.JSONB(), nullable=False, server_default=sa.text("'[]'::jsonb"),
    ))


def downgrade() -> None:
    op.drop_column('engine_health', 'account_problems')
