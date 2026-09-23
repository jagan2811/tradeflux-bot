"""Add leg/oco_group_id to order_executions (S-2 groundwork)

Revision ID: 4f4794406088
Revises: 82afaa51c6d8
Create Date: 2026-09-22 00:00:00.000000

Purely additive relational metadata -- see ORDER_LIFECYCLE_AUDIT.md's S-2
recommendation. Both columns are nullable and populated only going
forward (execution/oms/order_manager.py's order-creation call sites);
existing rows get NULL. Fill-matching and leg/OCO lookups still go
through the existing client_order_id string convention everywhere --
this migration lays groundwork for future code to use real columns
instead, it does not change any matching behavior itself.
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


revision: str = '4f4794406088'
down_revision: Union[str, None] = '82afaa51c6d8'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column('order_executions', sa.Column('leg', sa.String(length=20), nullable=True))
    op.add_column('order_executions', sa.Column('oco_group_id', sa.String(length=50), nullable=True))
    op.create_index(op.f('ix_order_executions_oco_group_id'), 'order_executions', ['oco_group_id'], unique=False)


def downgrade() -> None:
    op.drop_index(op.f('ix_order_executions_oco_group_id'), table_name='order_executions')
    op.drop_column('order_executions', 'oco_group_id')
    op.drop_column('order_executions', 'leg')
