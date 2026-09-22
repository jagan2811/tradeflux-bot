"""Add funding_fee_events table

Revision ID: 7ba3824bc442
Revises: 9524fb4ae246
Create Date: 2026-09-22 00:00:00.000000

Backs apps/worker/trading_engine.py's _poll_funding_fees, which pulls
GET /fapi/v1/income?incomeType=FUNDING_FEE so real funding fees (charged
or paid every 8h on any open perpetual position -- previously invisible
to this codebase everywhere) count toward equity via
TradingRepository.get_current_equity.
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


revision: str = '7ba3824bc442'
down_revision: Union[str, None] = '9524fb4ae246'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        'funding_fee_events',
        sa.Column('id', sa.BigInteger(), nullable=False),
        sa.Column('symbol', sa.String(length=20), nullable=False),
        sa.Column('income', sa.Float(), nullable=False),
        sa.Column('income_time', sa.DateTime(), nullable=False),
        sa.Column('created_at', sa.DateTime(), nullable=True),
        sa.PrimaryKeyConstraint('id'),
    )
    op.create_index(op.f('ix_funding_fee_events_symbol'), 'funding_fee_events', ['symbol'], unique=False)
    op.create_index(op.f('ix_funding_fee_events_income_time'), 'funding_fee_events', ['income_time'], unique=False)


def downgrade() -> None:
    op.drop_index(op.f('ix_funding_fee_events_income_time'), table_name='funding_fee_events')
    op.drop_index(op.f('ix_funding_fee_events_symbol'), table_name='funding_fee_events')
    op.drop_table('funding_fee_events')
