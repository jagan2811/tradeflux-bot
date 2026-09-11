"""Add max_hold_minutes to bot_configs

Revision ID: a7e3f1c9b2d4
Revises: f4a9c2e7b3d1
Create Date: 2026-09-12 06:00:00.000000
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


revision: str = 'a7e3f1c9b2d4'
down_revision: Union[str, None] = 'f4a9c2e7b3d1'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

def upgrade() -> None:
    op.add_column(
        'bot_configs',
        sa.Column('max_hold_minutes', sa.Integer(), nullable=True),
    )

def downgrade() -> None:
    op.drop_column('bot_configs', 'max_hold_minutes')
