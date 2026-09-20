"""Add wrapper_pid to process_heartbeats

Revision ID: 38edfc7d15f6
Revises: 49be890d5e35
Create Date: 2026-09-21 00:00:00.000000
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


revision: str = '38edfc7d15f6'
down_revision: Union[str, None] = '49be890d5e35'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

def upgrade() -> None:
    op.add_column('process_heartbeats', sa.Column('wrapper_pid', sa.Integer(), nullable=True))

def downgrade() -> None:
    op.drop_column('process_heartbeats', 'wrapper_pid')
