"""Add live_prices table

Revision ID: b7d3e9f5a1c8
Revises: a4f7c1b9e3d2
Create Date: 2026-09-11 08:30:00.000000
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


revision: str = 'b7d3e9f5a1c8'
down_revision: Union[str, None] = 'a4f7c1b9e3d2'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

def upgrade() -> None:
    op.create_table(
        'live_prices',
        sa.Column('symbol', sa.String(length=20), primary_key=True),
        sa.Column('price', sa.Float(), nullable=False),
        sa.Column('updated_at', sa.DateTime(), nullable=False),
    )

def downgrade() -> None:
    op.drop_table('live_prices')
