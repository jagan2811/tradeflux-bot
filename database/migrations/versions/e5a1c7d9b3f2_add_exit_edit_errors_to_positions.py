"""Add positions.exit_edit_errors (why the last take-profit / stop-loss edit was refused)

Revision ID: e5a1c7d9b3f2
Revises: d8f3b6a2c9e1
Create Date: 2026-09-30 00:00:00.000000
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql


revision: str = 'e5a1c7d9b3f2'
down_revision: Union[str, None] = 'd8f3b6a2c9e1'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column('positions', sa.Column('exit_edit_errors', postgresql.JSONB(), nullable=True))


def downgrade() -> None:
    op.drop_column('positions', 'exit_edit_errors')
