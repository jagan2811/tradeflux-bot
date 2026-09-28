from sqlalchemy import BigInteger, Column, DateTime, Float, Index, Integer, String

from database.models.orm_base import Base
from core.time_utils import utcnow


class SignalRecord(Base):
    """
    Every strategy signal the trading engine evaluated, for the Coin Signal
    Analytics tab. Written by TradingEngine (via database/signal_store.py)
    at the moment it decides what to do with the signal:

      decision = 'skipped'   the engine's own filters dropped it
                             (skip_reason: below min confidence, shorts off)
      decision = 'blocked'   OrderManager.submit_entry refused it
                             (skip_reason: risk limit, already in a position...)
      decision = 'submitted' an entry order was created (client_order_id)

    What happened to a submitted signal afterwards -- executed, failed,
    pending -- is NOT copied here: it is read from order_executions by
    client_order_id at query time, so retries, partial fills and late
    reconciliation can never make the two disagree or double count.
    Rows older than 90 days are pruned by the recorder.
    """
    __tablename__ = "signals"

    id = Column(BigInteger, primary_key=True, autoincrement=True)
    created_at = Column(DateTime, nullable=False, default=utcnow)
    bot_id = Column(Integer, nullable=True)
    strategy_id = Column(String(50), nullable=False)
    symbol = Column(String(20), nullable=False)
    side = Column(String(4), nullable=False)          # BUY / SELL
    confidence = Column(Float, nullable=False)        # 0-1
    entry_price = Column(Float, nullable=True)
    take_profit = Column(Float, nullable=True)
    stop_loss = Column(Float, nullable=True)
    decision = Column(String(10), nullable=False)
    skip_reason = Column(String(255), nullable=True)
    client_order_id = Column(String(64), nullable=True, index=True)

    __table_args__ = (
        Index("ix_signals_created_at", "created_at"),
        Index("ix_signals_symbol_created_at", "symbol", "created_at"),
    )
