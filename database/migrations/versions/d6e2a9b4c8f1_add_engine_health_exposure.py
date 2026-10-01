"""engine_health.exposure: the BTC-weighted exposure and beta status the Risk tab shows

Revision ID: d6e2a9b4c8f1
Revises: c4e7a1d9f2b6
Create Date: 2026-10-01 18:00:00.000000
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB


revision: str = 'd6e2a9b4c8f1'
down_revision: Union[str, None] = 'c4e7a1d9f2b6'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column('engine_health', sa.Column('exposure', JSONB(), nullable=True))


def downgrade() -> None:
    op.drop_column('engine_health', 'exposure')
