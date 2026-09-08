"""OMS position ledger, system/bot tables, and order_executions columns

Replaces the ad hoc raw-SQL table creation in create_table.py
(bot_configs, system_flags, bot_status) with real, Alembic-managed
tables, and adds the columns order execution/position tracking
actually needs (bot_id, strategy_id, avg_fill_price, commission,
position linkage, rejection/review reason).

Revision ID: 6f997efdc579
Revises: 09cbd3361746
Create Date: 2026-09-08 00:00:00.000000
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


revision: str = '6f997efdc579'
down_revision: Union[str, None] = '09cbd3361746'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # --- order_executions: new columns for the rewritten OMS -------------
    op.add_column('order_executions', sa.Column('bot_id', sa.Integer(), nullable=True))
    op.add_column('order_executions', sa.Column('strategy_id', sa.String(length=50), nullable=True))
    op.add_column('order_executions', sa.Column('review_reason', sa.String(length=255), nullable=True))
    op.add_column('order_executions', sa.Column('avg_fill_price', sa.Float(), nullable=True))
    op.add_column('order_executions', sa.Column('commission_paid', sa.Float(), nullable=True, server_default='0'))
    op.add_column('order_executions', sa.Column('commission_asset', sa.String(length=10), nullable=True))
    op.add_column('order_executions', sa.Column('position_id', sa.Integer(), nullable=True))
    op.add_column('order_executions', sa.Column('rejection_reason', sa.String(length=255), nullable=True))
    op.create_index(op.f('ix_order_executions_bot_id'), 'order_executions', ['bot_id'], unique=False)
    op.create_index(op.f('ix_order_executions_strategy_id'), 'order_executions', ['strategy_id'], unique=False)
    op.create_index(op.f('ix_order_executions_position_id'), 'order_executions', ['position_id'], unique=False)

    # PENDING_NEW is a new enum value used before a broker ack is received.
    op.execute("ALTER TYPE orderstatus ADD VALUE IF NOT EXISTS 'PENDING_NEW'")

    # --- positions: the position ledger -----------------------------------
    op.create_table(
        'positions',
        sa.Column('id', sa.Integer(), autoincrement=True, nullable=False),
        sa.Column('bot_id', sa.Integer(), nullable=False),
        sa.Column('strategy_id', sa.String(length=50), nullable=False),
        sa.Column('symbol', sa.String(length=20), nullable=False),
        sa.Column('side', sa.Enum('LONG', 'SHORT', 'BOTH', name='positionside'), nullable=False),
        sa.Column('size', sa.Float(), nullable=False),
        sa.Column('avg_entry_price', sa.Float(), nullable=False),
        sa.Column('realized_pnl', sa.Float(), nullable=False),
        sa.Column('commission_paid', sa.Float(), nullable=False),
        sa.Column('take_profit_price', sa.Float(), nullable=True),
        sa.Column('stop_loss_price', sa.Float(), nullable=True),
        sa.Column('status', sa.Enum('OPEN', 'CLOSED', name='positionstatus'), nullable=False),
        sa.Column('opened_at', sa.DateTime(), nullable=True),
        sa.Column('closed_at', sa.DateTime(), nullable=True),
        sa.Column('updated_at', sa.DateTime(), nullable=True),
        sa.PrimaryKeyConstraint('id'),
    )
    op.create_index(op.f('ix_positions_bot_id'), 'positions', ['bot_id'], unique=False)
    op.create_index(op.f('ix_positions_strategy_id'), 'positions', ['strategy_id'], unique=False)
    op.create_index(op.f('ix_positions_symbol'), 'positions', ['symbol'], unique=False)
    op.create_index(op.f('ix_positions_status'), 'positions', ['status'], unique=False)

    # --- system_flags -------------------------------------------------------
    op.create_table(
        'system_flags',
        sa.Column('key', sa.String(length=50), nullable=False),
        sa.Column('value', sa.Boolean(), nullable=False),
        sa.PrimaryKeyConstraint('key'),
    )

    # --- bot_status -----------------------------------------------------
    op.create_table(
        'bot_status',
        sa.Column('bot_id', sa.Integer(), nullable=False),
        sa.Column('status', sa.String(length=10), nullable=False),
        sa.Column('updated_at', sa.DateTime(), nullable=True),
        sa.PrimaryKeyConstraint('bot_id'),
    )

    # --- bot_configs (formalizing the table create_table.py used to own) --
    op.create_table(
        'bot_configs',
        sa.Column('bot_id', sa.Integer(), autoincrement=True, nullable=False),
        sa.Column('investment_amount', sa.Float(), nullable=True),
        sa.Column('grid_lower', sa.Float(), nullable=True),
        sa.Column('grid_upper', sa.Float(), nullable=True),
        sa.Column('grids', sa.Integer(), nullable=True),
        sa.Column('stop_loss_pct', sa.Float(), nullable=True),
        sa.Column('take_profit_pct', sa.Float(), nullable=True),
        sa.Column('auto_compound', sa.Boolean(), nullable=True),
        sa.PrimaryKeyConstraint('bot_id'),
    )
    op.create_index(op.f('ix_bot_configs_bot_id'), 'bot_configs', ['bot_id'], unique=False)

    # --- daily_equity_snapshots ------------------------------------------
    op.create_table(
        'daily_equity_snapshots',
        sa.Column('trading_day', sa.Date(), nullable=False),
        sa.Column('starting_equity', sa.Float(), nullable=False),
        sa.PrimaryKeyConstraint('trading_day'),
    )


def downgrade() -> None:
    op.drop_table('daily_equity_snapshots')
    op.drop_index(op.f('ix_bot_configs_bot_id'), table_name='bot_configs')
    op.drop_table('bot_configs')
    op.drop_table('bot_status')
    op.drop_table('system_flags')
    op.drop_index(op.f('ix_positions_status'), table_name='positions')
    op.drop_index(op.f('ix_positions_symbol'), table_name='positions')
    op.drop_index(op.f('ix_positions_strategy_id'), table_name='positions')
    op.drop_index(op.f('ix_positions_bot_id'), table_name='positions')
    op.drop_table('positions')

    op.drop_index(op.f('ix_order_executions_position_id'), table_name='order_executions')
    op.drop_index(op.f('ix_order_executions_strategy_id'), table_name='order_executions')
    op.drop_index(op.f('ix_order_executions_bot_id'), table_name='order_executions')
    op.drop_column('order_executions', 'rejection_reason')
    op.drop_column('order_executions', 'position_id')
    op.drop_column('order_executions', 'commission_asset')
    op.drop_column('order_executions', 'commission_paid')
    op.drop_column('order_executions', 'avg_fill_price')
    op.drop_column('order_executions', 'review_reason')
    op.drop_column('order_executions', 'strategy_id')
    op.drop_column('order_executions', 'bot_id')
    # Note: PostgreSQL cannot drop a single value from an enum type, so
    # 'PENDING_NEW' is left in the orderstatus enum on downgrade.
