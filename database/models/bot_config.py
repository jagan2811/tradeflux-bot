# database/models/bot_config.py
from sqlalchemy import Column, Integer, Float, Boolean
from database.models.orm_base import Base

class BotConfig(Base):
    """
    Per-bot user-configurable constraints (investment amount, grid band,
    stop-loss/take-profit percentages, auto-compound). Relocated here from
    core/models/bot_config.py for consistency: core/models holds Pydantic
    domain models (enums.py, events.py); database/models holds the
    SQLAlchemy ORM layer.
    """
    __tablename__ = "bot_configs"

    bot_id = Column(Integer, primary_key=True, autoincrement=True, index=True)
    investment_amount = Column(Float, default=10000.0)
    grid_lower = Column(Float, default=25000.0)
    grid_upper = Column(Float, default=45000.0)
    grids = Column(Integer, default=20)
    stop_loss_pct = Column(Float, default=5.0)
    take_profit_pct = Column(Float, default=10.0)
    auto_compound = Column(Boolean, default=True)
    leverage = Column(Float, default=5.0)

    # False means this bot's positions get no stop-loss bracket leg at
    # all -- see execution/oms/order_manager.py's _place_exit_brackets and
    # guard_naked_positions, both of which read this before treating a
    # missing SL as something to (re-)arm.
    stop_loss_enabled = Column(Boolean, default=True)

    # Force-close a position at market if neither its stop-loss nor its
    # take-profit has triggered within this many minutes of opening. NULL
    # (the default) means no deadline -- a position can sit open
    # indefinitely, same as before this column existed. Checked by
    # TradingEngine._poll_position_timeouts.
    max_hold_minutes = Column(Integer, nullable=True, default=None)
