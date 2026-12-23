"""Add dashboard_password (a password set with a reset code)

Revision ID: e4a9c7d2b6f1
Revises: d7f1b3a9e2c4
Create Date: 2026-12-23 00:00:00.000000
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


revision: str = 'e4a9c7d2b6f1'
down_revision: Union[str, None] = 'd7f1b3a9e2c4'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # One row (id 1). password_hash is scrypt; replaces_env_hash is the SHA-256
    # of the .env hash it stands in for (core/auth.py).
    op.create_table(
        'dashboard_password',
        sa.Column('id', sa.Integer(), primary_key=True, autoincrement=False),
        sa.Column('password_hash', sa.String(300), nullable=False),
        sa.Column('replaces_env_hash', sa.String(64), nullable=False),
        sa.Column('changed_at', sa.DateTime(), nullable=False),
        sa.CheckConstraint('id = 1', name='ck_dashboard_password_one_row'),
    )


def downgrade() -> None:
    op.drop_table('dashboard_password')
