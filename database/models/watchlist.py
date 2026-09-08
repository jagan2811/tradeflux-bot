from sqlalchemy import Column, String, DateTime
from datetime import datetime

from database.models.orm_base import Base


class WatchlistSymbol(Base):
    """
    User-added symbols beyond the built-in ticker watchlist
    (BTC/ETH/SOL/BNB/XRP/DOGE/ADA/AVAX/LINK, hardcoded in
    apps/worker/trading_engine.py). Global, not per-browser — adding one
    here is what makes the engine actually subscribe to it on Binance's
    live feed, so every viewer of the dashboard sees the same real price.
    """
    __tablename__ = "watchlist_symbols"

    symbol = Column(String(20), primary_key=True)
    added_at = Column(DateTime, default=datetime.utcnow)
