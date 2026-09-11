"""Add system_settings table

Revision ID: d2f8a6c1e4b7
Revises: b7d3e9f5a1c8
Create Date: 2026-09-11 09:00:00.000000
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


revision: str = 'd2f8a6c1e4b7'
down_revision: Union[str, None] = 'b7d3e9f5a1c8'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

def upgrade() -> None:
    op.create_table(
        'system_settings',
        sa.Column('key', sa.String(length=50), primary_key=True),
        sa.Column('value', sa.Float(), nullable=False),
    )

def downgrade() -> None:
    op.drop_table('system_settings')
