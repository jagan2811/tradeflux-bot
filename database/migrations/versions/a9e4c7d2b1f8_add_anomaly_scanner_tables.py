"""Add anomaly scanner tables

Revision ID: a9e4c7d2b1f8
Revises: c20d4df134b2
Create Date: 2026-09-26 00:00:00.000000
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


revision: str = 'a9e4c7d2b1f8'
down_revision: Union[str, None] = 'c20d4df134b2'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        'anomaly_scans',
        sa.Column('id', sa.Integer(), primary_key=True),
        sa.Column('trigger', sa.String(20), nullable=False),
        sa.Column('status', sa.String(20), nullable=False),
        sa.Column('started_at', sa.DateTime(), nullable=False),
        sa.Column('finished_at', sa.DateTime(), nullable=True),
        sa.Column('duration_ms', sa.Integer(), nullable=True),
        sa.Column('checks_run', sa.Integer(), nullable=False, server_default='0'),
        sa.Column('checks_failed', sa.Integer(), nullable=False, server_default='0'),
        sa.Column('findings', sa.Integer(), nullable=False, server_default='0'),
        sa.Column('critical', sa.Integer(), nullable=False, server_default='0'),
        sa.Column('warning', sa.Integer(), nullable=False, server_default='0'),
        sa.Column('info', sa.Integer(), nullable=False, server_default='0'),
        sa.Column('new_findings', sa.Integer(), nullable=False, server_default='0'),
        sa.Column('resolved', sa.Integer(), nullable=False, server_default='0'),
        sa.Column('error', sa.Text(), nullable=True),
    )
    op.create_index('ix_anomaly_scans_started_at', 'anomaly_scans', ['started_at'])
    op.create_table(
        'anomalies',
        sa.Column('id', sa.Integer(), primary_key=True),
        sa.Column('fingerprint', sa.String(200), nullable=False),
        sa.Column('check_key', sa.String(60), nullable=False),
        sa.Column('category', sa.String(20), nullable=False),
        sa.Column('severity', sa.String(10), nullable=False),
        sa.Column('component', sa.String(120), nullable=False),
        sa.Column('title', sa.String(200), nullable=False),
        sa.Column('detail', sa.Text(), nullable=False),
        sa.Column('recommendation', sa.Text(), nullable=False),
        sa.Column('data', sa.JSON(), nullable=True),
        sa.Column('status', sa.String(20), nullable=False, server_default='open'),
        sa.Column('first_seen_at', sa.DateTime(), nullable=False),
        sa.Column('last_seen_at', sa.DateTime(), nullable=False),
        sa.Column('resolved_at', sa.DateTime(), nullable=True),
        sa.Column('acknowledged_at', sa.DateTime(), nullable=True),
        sa.Column('occurrences', sa.Integer(), nullable=False, server_default='1'),
        sa.Column('last_scan_id', sa.Integer(), nullable=True),
    )
    op.create_index('ix_anomalies_status', 'anomalies', ['status'])
    op.create_index('ix_anomalies_fingerprint', 'anomalies', ['fingerprint'])


def downgrade() -> None:
    op.drop_index('ix_anomalies_fingerprint', table_name='anomalies')
    op.drop_index('ix_anomalies_status', table_name='anomalies')
    op.drop_table('anomalies')
    op.drop_index('ix_anomaly_scans_started_at', table_name='anomaly_scans')
    op.drop_table('anomaly_scans')
