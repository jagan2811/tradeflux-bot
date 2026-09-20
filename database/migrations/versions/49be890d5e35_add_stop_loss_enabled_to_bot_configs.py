"""Add stop_loss_enabled to bot_configs

Revision ID: 49be890d5e35
Revises: bb07209b39b7
Create Date: 2026-09-21 00:00:00.000000
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


revision: str = '49be890d5e35'
down_revision: Union[str, None] = 'bb07209b39b7'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

def upgrade() -> None:
    op.add_column('bot_configs', sa.Column('stop_loss_enabled', sa.Boolean(), nullable=False, server_default=sa.true()))

def downgrade() -> None:
    op.drop_column('bot_configs', 'stop_loss_enabled')
