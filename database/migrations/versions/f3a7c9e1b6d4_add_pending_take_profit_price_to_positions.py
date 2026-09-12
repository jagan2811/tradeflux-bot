"""Add pending_take_profit_price to positions

Revision ID: f3a7c9e1b6d4
Revises: e7f1a4b8c2d5
Create Date: 2026-09-12 00:00:00.000000
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


revision: str = 'f3a7c9e1b6d4'
down_revision: Union[str, None] = 'e7f1a4b8c2d5'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

def upgrade() -> None:
    op.add_column('positions', sa.Column('pending_take_profit_price', sa.Float(), nullable=True))

def downgrade() -> None:
    op.drop_column('positions', 'pending_take_profit_price')
