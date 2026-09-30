"""Backtesting: runs, their trades, equity, daily stats and risk events, and history downloads

Revision ID: c4e7a1d9f2b6
Revises: b8d1f4a7c2e5
Create Date: 2026-10-01 00:00:00.000000
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB


revision: str = 'c4e7a1d9f2b6'
down_revision: Union[str, None] = 'b8d1f4a7c2e5'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # One row per backtest: its configuration (enough to rerun it), where it
    # is, and its results. Candles aren't copied -- the run records a
    # fingerprint of the cached files it read instead.
    op.create_table(
        'backtest_runs',
        sa.Column('id', sa.Integer(), primary_key=True),
        sa.Column('name', sa.String(120), nullable=False),
        sa.Column('status', sa.String(12), nullable=False, server_default='queued'),
        sa.Column('strategy_id', sa.String(50), nullable=False),
        sa.Column('config', JSONB(), nullable=False),
        sa.Column('symbols', JSONB(), nullable=False),
        sa.Column('source', sa.String(10), nullable=False),
        sa.Column('start_at', sa.DateTime(), nullable=False),
        sa.Column('end_at', sa.DateTime(), nullable=False),
        sa.Column('created_at', sa.DateTime(), nullable=False, server_default=sa.text("(NOW() AT TIME ZONE 'UTC')")),
        sa.Column('started_at', sa.DateTime(), nullable=True),
        sa.Column('finished_at', sa.DateTime(), nullable=True),
        sa.Column('heartbeat_at', sa.DateTime(), nullable=True),
        sa.Column('progress', sa.Float(), nullable=False, server_default='0'),
        sa.Column('progress_detail', JSONB(), nullable=True),
        sa.Column('cancel_requested', sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column('error', sa.Text(), nullable=True),
        sa.Column('metrics', JSONB(), nullable=True),
        sa.Column('fingerprint', JSONB(), nullable=True),
    )
    op.create_index('ix_backtest_runs_status', 'backtest_runs', ['status'])

    op.create_table(
        'backtest_trades',
        sa.Column('id', sa.BigInteger(), primary_key=True),
        sa.Column('run_id', sa.Integer(), sa.ForeignKey('backtest_runs.id', ondelete='CASCADE'), nullable=False),
        sa.Column('trade_no', sa.Integer(), nullable=False),
        sa.Column('symbol', sa.String(30), nullable=False),
        sa.Column('side', sa.SmallInteger(), nullable=False),
        sa.Column('entry_time', sa.DateTime(), nullable=False),
        sa.Column('entry_price', sa.Float(), nullable=False),
        sa.Column('exit_time', sa.DateTime(), nullable=True),
        sa.Column('exit_price', sa.Float(), nullable=True),
        sa.Column('qty', sa.Float(), nullable=False),
        sa.Column('leverage', sa.Float(), nullable=False),
        sa.Column('margin', sa.Float(), nullable=False),
        sa.Column('take_profit', sa.Float(), nullable=True),
        sa.Column('stop_loss', sa.Float(), nullable=True),
        sa.Column('initial_stop', sa.Float(), nullable=True),
        sa.Column('entry_fee', sa.Float(), nullable=False),
        sa.Column('exit_fee', sa.Float(), nullable=False),
        sa.Column('funding', sa.Float(), nullable=False),
        sa.Column('gross_pnl', sa.Float(), nullable=True),
        sa.Column('net_pnl', sa.Float(), nullable=True),
        sa.Column('return_pct', sa.Float(), nullable=True),
        sa.Column('exit_reason', sa.String(20), nullable=False),
        sa.Column('adverse_pct', sa.Float(), nullable=False),
        sa.Column('confidence', sa.Float(), nullable=True),
    )
    op.create_index('ix_backtest_trades_run', 'backtest_trades', ['run_id', 'trade_no'])

    # Equity over time, downsampled to at most a few thousand points per run;
    # equity_min keeps each bucket's low so drawdowns survive the downsampling.
    op.create_table(
        'backtest_equity',
        sa.Column('run_id', sa.Integer(), sa.ForeignKey('backtest_runs.id', ondelete='CASCADE'), primary_key=True),
        sa.Column('t', sa.DateTime(), primary_key=True),
        sa.Column('equity', sa.Float(), nullable=False),
        sa.Column('equity_min', sa.Float(), nullable=False),
        sa.Column('open_positions', sa.Integer(), nullable=False),
        sa.Column('exposure', sa.Float(), nullable=False),
    )

    op.create_table(
        'backtest_daily',
        sa.Column('run_id', sa.Integer(), sa.ForeignKey('backtest_runs.id', ondelete='CASCADE'), primary_key=True),
        sa.Column('day', sa.Date(), primary_key=True),
        sa.Column('start_equity', sa.Float(), nullable=False),
        sa.Column('end_equity', sa.Float(), nullable=False),
        sa.Column('min_equity', sa.Float(), nullable=False),
        sa.Column('max_equity', sa.Float(), nullable=False),
        sa.Column('pnl', sa.Float(), nullable=False),
        sa.Column('entries', sa.Integer(), nullable=False),
        sa.Column('exits', sa.Integer(), nullable=False),
    )

    op.create_table(
        'backtest_events',
        sa.Column('id', sa.BigInteger(), primary_key=True),
        sa.Column('run_id', sa.Integer(), sa.ForeignKey('backtest_runs.id', ondelete='CASCADE'), nullable=False),
        sa.Column('time', sa.DateTime(), nullable=False),
        sa.Column('kind', sa.String(30), nullable=False),
        sa.Column('detail', JSONB(), nullable=True),
    )
    op.create_index('ix_backtest_events_run', 'backtest_events', ['run_id'])

    # History downloads the Backtesting screen asked for (data.binance.vision).
    op.create_table(
        'data_downloads',
        sa.Column('id', sa.Integer(), primary_key=True),
        sa.Column('symbols', JSONB(), nullable=False),
        sa.Column('first_month', sa.String(7), nullable=False),
        sa.Column('last_month', sa.String(7), nullable=False),
        sa.Column('status', sa.String(12), nullable=False, server_default='queued'),
        sa.Column('progress', sa.Float(), nullable=False, server_default='0'),
        sa.Column('detail', JSONB(), nullable=True),
        sa.Column('error', sa.Text(), nullable=True),
        sa.Column('created_at', sa.DateTime(), nullable=False, server_default=sa.text("(NOW() AT TIME ZONE 'UTC')")),
        sa.Column('started_at', sa.DateTime(), nullable=True),
        sa.Column('finished_at', sa.DateTime(), nullable=True),
    )


def downgrade() -> None:
    op.drop_table('data_downloads')
    op.drop_table('backtest_events')
    op.drop_table('backtest_daily')
    op.drop_table('backtest_equity')
    op.drop_table('backtest_trades')
    op.drop_table('backtest_runs')
