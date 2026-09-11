"""Add dead_check_count to order_executions

Revision ID: f4a9c2e7b3d1
Revises: d2f8a6c1e4b7
Create Date: 2026-09-11 18:20:00.000000
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


revision: str = 'f4a9c2e7b3d1'
down_revision: Union[str, None] = 'd2f8a6c1e4b7'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

def upgrade() -> None:
    op.add_column(
        'order_executions',
        sa.Column('dead_check_count', sa.Integer(), nullable=False, server_default='0'),
    )

def downgrade() -> None:
    op.drop_column('order_executions', 'dead_check_count')
