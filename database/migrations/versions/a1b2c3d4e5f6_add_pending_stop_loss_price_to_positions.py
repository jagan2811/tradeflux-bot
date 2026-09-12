"""Add pending_stop_loss_price to positions

Revision ID: a1b2c3d4e5f6
Revises: f3a7c9e1b6d4
Create Date: 2026-09-12 00:00:00.000000
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


revision: str = 'a1b2c3d4e5f6'
down_revision: Union[str, None] = 'f3a7c9e1b6d4'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

def upgrade() -> None:
    op.add_column('positions', sa.Column('pending_stop_loss_price', sa.Float(), nullable=True))

def downgrade() -> None:
    op.drop_column('positions', 'pending_stop_loss_price')
