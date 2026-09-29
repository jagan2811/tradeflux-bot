"""Add emergency_events (stop / close-all / resume requests and their outcome) and engine_health

Revision ID: d8f3b6a2c9e1
Revises: c7e2a9d4f1b3
Create Date: 2026-09-29 00:00:00.000000
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql


revision: str = 'd8f3b6a2c9e1'
down_revision: Union[str, None] = 'c7e2a9d4f1b3'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        'emergency_events',
        sa.Column('id', sa.BigInteger(), primary_key=True, autoincrement=True),
        sa.Column('created_at', sa.DateTime(), nullable=False),
        sa.Column('action', sa.String(20), nullable=False),
        sa.Column('source', sa.String(30), nullable=False),
        sa.Column('status', sa.String(20), nullable=False, server_default='requested'),
        sa.Column('acknowledged_at', sa.DateTime(), nullable=True),
        sa.Column('completed_at', sa.DateTime(), nullable=True),
        sa.Column('steps', postgresql.JSONB(), nullable=False, server_default=sa.text("'[]'::jsonb")),
        sa.Column('error', sa.String(500), nullable=True),
    )
    op.create_index('ix_emergency_events_status', 'emergency_events', ['status'])
    op.create_index('ix_emergency_events_created_at', 'emergency_events', ['created_at'])

    op.create_table(
        'engine_health',
        sa.Column('id', sa.Integer(), primary_key=True),
        sa.Column('instance_id', sa.String(36), nullable=False),
        sa.Column('user_stream_connected', sa.Boolean(), nullable=True),
        sa.Column('last_broker_reconcile_at', sa.DateTime(), nullable=True),
        sa.Column('updated_at', sa.DateTime(), nullable=False),
    )


def downgrade() -> None:
    op.drop_table('engine_health')
    op.drop_table('emergency_events')
