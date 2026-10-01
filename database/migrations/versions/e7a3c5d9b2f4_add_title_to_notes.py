"""notes.title: a heading for each note (the Notes page lists titles and expands to the message)

Revision ID: e7a3c5d9b2f4
Revises: d6e2a9b4c8f1
Create Date: 2026-10-02 00:00:00.000000
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


revision: str = 'e7a3c5d9b2f4'
down_revision: Union[str, None] = 'd6e2a9b4c8f1'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # Nullable: notes written before titles existed show their first line
    # as the title until they're edited.
    op.add_column('notes', sa.Column('title', sa.String(200), nullable=True))


def downgrade() -> None:
    op.drop_column('notes', 'title')
