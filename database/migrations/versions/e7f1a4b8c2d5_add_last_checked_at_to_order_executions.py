"""Add last_checked_at to order_executions

Revision ID: e7f1a4b8c2d5
Revises: d4a9e6c2f8b3
Create Date: 2026-09-12 16:00:00.000000
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


revision: str = 'e7f1a4b8c2d5'
down_revision: Union[str, None] = 'd4a9e6c2f8b3'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column('order_executions', sa.Column('last_checked_at', sa.DateTime(), nullable=True))


def downgrade() -> None:
    op.drop_column('order_executions', 'last_checked_at')
