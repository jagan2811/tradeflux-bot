"""Add trailing-stop columns to bot_configs

Revision ID: 82afaa51c6d8
Revises: 7ba3824bc442
Create Date: 2026-09-22 00:00:00.000000

Backs the optional per-bot trailing stop-loss (apps/worker/trading_engine.py's
_poll_trailing_stops): once a position has moved trailing_stop_activation_pct
in its favor, the stop-loss ratchets tighter behind price by
trailing_stop_distance_pct, locking in progressively more profit instead of
sitting at its original fixed distance for the position's entire life. Off
by default (trailing_stop_enabled=False) -- opt-in per bot, same pattern as
max_hold_minutes.
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


revision: str = '82afaa51c6d8'
down_revision: Union[str, None] = '7ba3824bc442'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column('bot_configs', sa.Column('trailing_stop_enabled', sa.Boolean(), nullable=False, server_default=sa.false()))
    op.add_column('bot_configs', sa.Column('trailing_stop_activation_pct', sa.Float(), nullable=False, server_default='1.0'))
    op.add_column('bot_configs', sa.Column('trailing_stop_distance_pct', sa.Float(), nullable=False, server_default='0.5'))


def downgrade() -> None:
    op.drop_column('bot_configs', 'trailing_stop_distance_pct')
    op.drop_column('bot_configs', 'trailing_stop_activation_pct')
    op.drop_column('bot_configs', 'trailing_stop_enabled')
