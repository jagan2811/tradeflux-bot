"""Add goal_board_days table

Revision ID: b7c8d9e0f1a2
Revises: a1b2c3d4e5f6
Create Date: 2026-09-12 00:00:00.000000
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


revision: str = 'b7c8d9e0f1a2'
down_revision: Union[str, None] = 'a1b2c3d4e5f6'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

def upgrade() -> None:
    op.create_table(
        'goal_board_days',
        sa.Column('day', sa.Integer(), primary_key=True),
        sa.Column('achieved_at', sa.DateTime(), nullable=False),
    )

def downgrade() -> None:
    op.drop_table('goal_board_days')
