"""Add dashboard_sessions (dashboard login sessions)

Revision ID: d7f1b3a9e2c4
Revises: c5e8a2d7f3b9
Create Date: 2026-10-27 00:00:00.000000
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


revision: str = 'd7f1b3a9e2c4'
down_revision: Union[str, None] = 'c5e8a2d7f3b9'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # token_hash is the SHA-256 of the cookie's random token -- the token
    # itself is never stored (core/auth.py).
    op.create_table(
        'dashboard_sessions',
        sa.Column('token_hash', sa.String(64), primary_key=True),
        sa.Column('username', sa.String(100), nullable=False),
        sa.Column('created_at', sa.DateTime(), nullable=False),
        sa.Column('expires_at', sa.DateTime(), nullable=False),
        sa.Column('last_seen_at', sa.DateTime(), nullable=False),
        sa.Column('user_agent', sa.String(300), nullable=True),
    )
    op.create_index('ix_dashboard_sessions_expires_at', 'dashboard_sessions', ['expires_at'])


def downgrade() -> None:
    op.drop_index('ix_dashboard_sessions_expires_at', table_name='dashboard_sessions')
    op.drop_table('dashboard_sessions')
