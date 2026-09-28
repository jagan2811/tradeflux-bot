"""Add signals (every evaluated strategy signal, for Signal Analytics)

Revision ID: c7e2a9d4f1b3
Revises: b3d8f1a6c4e2
Create Date: 2026-09-29 00:00:00.000000
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


revision: str = 'c7e2a9d4f1b3'
down_revision: Union[str, None] = 'b3d8f1a6c4e2'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        'signals',
        sa.Column('id', sa.BigInteger(), primary_key=True, autoincrement=True),
        sa.Column('created_at', sa.DateTime(), nullable=False),
        sa.Column('bot_id', sa.Integer(), nullable=True),
        sa.Column('strategy_id', sa.String(50), nullable=False),
        sa.Column('symbol', sa.String(20), nullable=False),
        sa.Column('side', sa.String(4), nullable=False),
        sa.Column('confidence', sa.Float(), nullable=False),
        sa.Column('entry_price', sa.Float(), nullable=True),
        sa.Column('take_profit', sa.Float(), nullable=True),
        sa.Column('stop_loss', sa.Float(), nullable=True),
        sa.Column('decision', sa.String(10), nullable=False),
        sa.Column('skip_reason', sa.String(255), nullable=True),
        sa.Column('client_order_id', sa.String(64), nullable=True),
    )
    op.create_index('ix_signals_created_at', 'signals', ['created_at'])
    op.create_index('ix_signals_symbol_created_at', 'signals', ['symbol', 'created_at'])
    op.create_index('ix_signals_client_order_id', 'signals', ['client_order_id'])


def downgrade() -> None:
    op.drop_table('signals')
