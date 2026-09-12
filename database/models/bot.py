from sqlalchemy import Column, Integer, String, DateTime, JSON
from datetime import datetime

from database.models.orm_base import Base


class Bot(Base):
    """
    A configured trading bot: which strategy it runs, on which symbol, and
    its display metadata. This is the authoritative source of bot identity
    -- api_server.py's GET /api/bots and trading_engine.py's active
    strategy list both build themselves from this table, rather than a
    hardcoded Python list, so bots can be created/deleted from the
    dashboard instead of only by editing source code.

    bot_configs (investment_amount/stop_loss_pct/etc.) and bot_status
    (Running/Paused/Stopped) stay separate tables keyed by this row's id,
    same as before -- deliberately no FK/cascade to positions or
    order_executions, so deleting a bot never destroys its trade history.
    """
    __tablename__ = "bots"

    id = Column(Integer, primary_key=True, autoincrement=True)
    name = Column(String, nullable=False)
    symbol = Column(String, nullable=False)
    strategy_id = Column(String, nullable=False)
    icon_str = Column(String, nullable=True)
    badge_color = Column(String, nullable=True)
    # Strategy-specific constructor overrides (e.g. fast_period/slow_period
    # for EMA_CROSS_V1, rsi_oversold/rsi_overbought for SCALPER_PRO_V1) --
    # a JSON blob rather than dedicated columns since each strategy class
    # takes a different set of knobs. trading_engine.py filters this
    # against each class's actual constructor signature before use.
    strategy_params = Column(JSON, nullable=True)
    created_at = Column(DateTime, nullable=False, default=datetime.utcnow)
