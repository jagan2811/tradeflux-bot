"""Add override exit-price columns to order_executions

Lets a strategy (e.g. the new grid strategy) dictate its own exact
TP/SL levels for a signal instead of always using the bot's
stop_loss_pct/take_profit_pct config — see core/models/events.py's
SignalEvent.take_profit_price/stop_loss_price and
execution/oms/order_manager.py._place_exit_brackets.

Revision ID: e12d2debe1c6
Revises: 6f997efdc579
Create Date: 2026-09-09 00:00:00.000000
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


revision: str = 'e12d2debe1c6'
down_revision: Union[str, None] = '6f997efdc579'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column('order_executions', sa.Column('override_take_profit_price', sa.Float(), nullable=True))
    op.add_column('order_executions', sa.Column('override_stop_loss_price', sa.Float(), nullable=True))


def downgrade() -> None:
    op.drop_column('order_executions', 'override_stop_loss_price')
    op.drop_column('order_executions', 'override_take_profit_price')
