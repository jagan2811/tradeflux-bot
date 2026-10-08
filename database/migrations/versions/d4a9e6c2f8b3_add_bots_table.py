"""Add bots table

Revision ID: d4a9e6c2f8b3
Revises: c3d8f2a5e6b1
Create Date: 2026-09-12 11:00:00.000000
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


revision: str = 'd4a9e6c2f8b3'
down_revision: Union[str, None] = 'c3d8f2a5e6b1'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

# The 55 bots that previously lived only as a hardcoded BOT_METADATA list
# in apps/api/api_server.py. This migration used to insert them, so every
# database that had bot_configs/positions rows for those ids kept them. It no
# longer does (8 Oct 2026): it only ever runs on a brand-new database, where
# they arrived as 51 "Running" bots with no settings, signalling but never
# trading, and taking the coins a user's own bots need. A new database now
# starts with no bots. Kept for the record of what the ids were.
_EXISTING_BOTS = [
    (1,  "EMA Trend BTC",    "BTCUSDT",      "EMA_CROSS_V1",   "₿", "bg-orange-500"),
    (2,  "Grid Trader ETH",  "ETHUSDT",      "GRID_V1",        "Ξ", "bg-blue-500"),
    (3,  "Scalper Pro SOL",  "SOLUSDT",      "SCALPER_PRO_V1", "◎", "bg-purple-500"),
    (4,  "Scalper Pro BTC",  "BTCUSDT",      "SCALPER_PRO_V1", "⚡", "bg-red-500"),
    (5,  "EMA Trend BNB",    "BNBUSDC",      "EMA_CROSS_V1",   "B", "bg-yellow-500"),
    (6,  "EMA Trend LINK",   "LINKUSDC",     "EMA_CROSS_V1",   "L", "bg-blue-600"),
    (7,  "EMA Trend ADA",    "ADAUSDC",      "EMA_CROSS_V1",   "A", "bg-indigo-500"),
    (8,  "EMA Trend LTC",    "LTCUSDC",      "EMA_CROSS_V1",   "Ł", "bg-slate-400"),
    (9,  "Grid Trader XRP",  "XRPUSDC",      "GRID_V1",        "X", "bg-slate-700"),
    (10, "Grid Trader XLM",  "XLMUSDT",      "GRID_V1",        "S", "bg-sky-500"),
    (11, "Grid Trader BCH",  "BCHUSDC",      "GRID_V1",        "B", "bg-emerald-600"),
    (12, "Grid Trader TRX",  "TRXUSDT",      "GRID_V1",        "T", "bg-red-600"),
    (13, "Scalper DOGE",     "DOGEUSDC",     "SCALPER_PRO_V1", "D", "bg-amber-500"),
    (14, "Scalper ZEC",      "ZECUSDC",      "SCALPER_PRO_V1", "Z", "bg-yellow-600"),
    (15, "Scalper HYPE",     "HYPEUSDT",     "SCALPER_PRO_V1", "H", "bg-teal-500"),
    (16, "Scalper XMR",      "XMRUSDT",      "SCALPER_PRO_V1", "M", "bg-orange-700"),
    (17, "Bollinger BTC",    "BTCUSDT",      "BOLLINGER_V1",   "β", "bg-cyan-600"),
    (18, "Bollinger ETH",    "ETHUSDT",      "BOLLINGER_V1",   "β", "bg-cyan-700"),
    (19, "Bollinger SOL",    "SOLUSDT",      "BOLLINGER_V1",   "β", "bg-cyan-800"),
    (20, "EMA Trend UNI",    "UNIUSDC",      "EMA_CROSS_V1",   "U", "bg-fuchsia-500"),
    (21, "Grid Trader AVAX", "AVAXUSDC",     "GRID_V1",        "A", "bg-lime-600"),
    (22, "Scalper HBAR",     "HBARUSDC",     "SCALPER_PRO_V1", "H", "bg-rose-500"),
    (23, "EMA Trend NEAR",   "NEARUSDC",     "EMA_CROSS_V1",   "N", "bg-violet-600"),
    (24, "Grid Trader SHIB", "1000SHIBUSDC", "GRID_V1",        "S", "bg-amber-600"),
    (25, "Scalper SUI",      "SUIUSDC",      "SCALPER_PRO_V1", "S", "bg-cyan-500"),
    (26, "EMA Trend TAO",    "TAOUSDT",      "EMA_CROSS_V1",   "T", "bg-emerald-500"),
    (27, "Grid Trader AAVE", "AAVEUSDC",     "GRID_V1",        "A", "bg-pink-600"),
    (28, "Scalper ASTER",    "ASTERUSDT",    "SCALPER_PRO_V1", "A", "bg-indigo-600"),
    (29, "EMA Trend DOT",    "DOTUSDT",      "EMA_CROSS_V1",   "D", "bg-orange-500"),
    (30, "Grid Trader ONDO", "ONDOUSDT",     "GRID_V1",        "O", "bg-teal-600"),
    (31, "Scalper MORPHO",   "MORPHOUSDT",   "SCALPER_PRO_V1", "M", "bg-sky-600"),
    (32, "EMA Trend ICP",    "ICPUSDT",      "EMA_CROSS_V1",   "I", "bg-fuchsia-600"),
    (33, "Grid Trader WLD",  "WLDUSDC",      "GRID_V1",        "W", "bg-lime-500"),
    (34, "Scalper ENA",      "ENAUSDC",      "SCALPER_PRO_V1", "E", "bg-rose-600"),
    (35, "EMA Trend PEPE",   "1000PEPEUSDC", "EMA_CROSS_V1",   "P", "bg-violet-500"),
    (36, "Grid Trader SKY",  "SKYUSDT",      "GRID_V1",        "S", "bg-amber-500"),
    (37, "Scalper ETC",      "ETCUSDT",      "SCALPER_PRO_V1", "E", "bg-cyan-600"),
    (38, "EMA Trend POL",    "POLUSDT",      "EMA_CROSS_V1",   "P", "bg-emerald-600"),
    (39, "Grid Trader KAS",  "KASUSDT",      "GRID_V1",        "K", "bg-pink-500"),
    (40, "Scalper ARB",      "ARBUSDC",      "SCALPER_PRO_V1", "A", "bg-indigo-500"),
    (41, "EMA Trend QNT",    "QNTUSDT",      "EMA_CROSS_V1",   "Q", "bg-orange-600"),
    (42, "Grid Trader ATOM", "ATOMUSDT",     "GRID_V1",        "A", "bg-teal-500"),
    (43, "Scalper ALGO",     "ALGOUSDT",     "SCALPER_PRO_V1", "A", "bg-sky-500"),
    (44, "EMA Trend JUP",    "JUPUSDT",      "EMA_CROSS_V1",   "J", "bg-fuchsia-500"),
    (45, "Grid Trader DASH", "DASHUSDT",     "GRID_V1",        "D", "bg-lime-600"),
    (46, "Scalper RENDER",   "RENDERUSDT",   "SCALPER_PRO_V1", "R", "bg-rose-500"),
    (47, "EMA Trend CAKE",   "CAKEUSDT",     "EMA_CROSS_V1",   "C", "bg-violet-600"),
    (48, "Grid Trader FIL",  "FILUSDC",      "GRID_V1",        "F", "bg-amber-600"),
    (49, "Scalper VET",      "VETUSDT",      "SCALPER_PRO_V1", "V", "bg-cyan-500"),
    (50, "EMA Trend INJ",    "INJUSDT",      "EMA_CROSS_V1",   "I", "bg-emerald-500"),
    (51, "Grid Trader APT",  "APTUSDT",      "GRID_V1",        "A", "bg-pink-600"),
    (52, "Scalper CRV",      "CRVUSDC",      "SCALPER_PRO_V1", "C", "bg-indigo-600"),
    (53, "EMA Trend STX",    "STXUSDT",      "EMA_CROSS_V1",   "S", "bg-orange-500"),
    (54, "Grid Trader PYTH", "PYTHUSDT",     "GRID_V1",        "P", "bg-teal-600"),
    (55, "Scalper FET",      "FETUSDT",      "SCALPER_PRO_V1", "F", "bg-sky-600"),
]


def upgrade() -> None:
    op.create_table(
        'bots',
        sa.Column('id', sa.Integer(), primary_key=True, autoincrement=True),
        sa.Column('name', sa.String(), nullable=False),
        sa.Column('symbol', sa.String(), nullable=False),
        sa.Column('strategy_id', sa.String(), nullable=False),
        sa.Column('icon_str', sa.String(), nullable=True),
        sa.Column('badge_color', sa.String(), nullable=True),
        sa.Column('strategy_params', sa.JSON(), nullable=True),
        sa.Column('created_at', sa.DateTime(), nullable=False),
    )

    # Ids 1-55 stay reserved for the old roster (see _EXISTING_BOTS), so
    # the first bot created from the dashboard gets id 56.
    op.execute("SELECT setval(pg_get_serial_sequence('bots', 'id'), 55, true)")


def downgrade() -> None:
    op.drop_table('bots')
