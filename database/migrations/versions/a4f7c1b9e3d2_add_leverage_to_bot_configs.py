"""Add leverage to bot_configs

Revision ID: a4f7c1b9e3d2
Revises: c6e9fdb48ea3
Create Date: 2026-09-10 22:15:00.000000
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


revision: str = 'a4f7c1b9e3d2'
down_revision: Union[str, None] = 'c6e9fdb48ea3'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

def upgrade() -> None:
    op.add_column('bot_configs', sa.Column('leverage', sa.Float(), nullable=True, server_default='5.0'))

def downgrade() -> None:
    op.drop_column('bot_configs', 'leverage')
