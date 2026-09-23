"""Add recompute_exits_after_fill to order_executions

Revision ID: c20d4df134b2
Revises: 4f4794406088
Create Date: 2026-09-23 00:00:00.000000

Backs GoalHunterStrategy's opt-in fix for a confirmed live incident: its
take-profit/stop-loss were computed as a percentage of the signal's
pre-trade price, then placed verbatim once the position filled. A large
enough slippage gap between signal and fill left the take-profit on the
wrong side of the REAL entry price for a long, which executed instantly
as an immediate loss (confirmed: -$22.55 in 2 seconds on a 10%-target
trade). See core/models/events.py's SignalEvent.recompute_exits_after_fill
docstring and execution/oms/order_manager.py's _place_exit_brackets.
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


revision: str = 'c20d4df134b2'
down_revision: Union[str, None] = '4f4794406088'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        'order_executions',
        sa.Column('recompute_exits_after_fill', sa.Boolean(), nullable=False, server_default=sa.false()),
    )


def downgrade() -> None:
    op.drop_column('order_executions', 'recompute_exits_after_fill')
