"""Add pid to process_heartbeats

Revision ID: bb07209b39b7
Revises: b7c8d9e0f1a2
Create Date: 2026-09-20 00:00:00.000000
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


revision: str = 'bb07209b39b7'
down_revision: Union[str, None] = 'b7c8d9e0f1a2'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

def upgrade() -> None:
    op.add_column('process_heartbeats', sa.Column('pid', sa.Integer(), nullable=True))

def downgrade() -> None:
    op.drop_column('process_heartbeats', 'pid')
