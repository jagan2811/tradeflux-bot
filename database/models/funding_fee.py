from sqlalchemy import Column, String, Float, DateTime, BigInteger
from database.models.orm_base import Base
from core.time_utils import utcnow


class FundingFeeEvent(Base):
    """
    One row per real Binance funding-fee settlement (charged or paid
    every 8h on any open perpetual futures position), pulled from
    GET /fapi/v1/income?incomeType=FUNDING_FEE -- see
    apps/worker/trading_engine.py's _poll_funding_fees.

    Existed nowhere in this codebase before: get_current_equity's local
    ledger (starting balance + realized PnL - commission + unrealized
    PnL) had no way to see this real, recurring cash flow at all, which
    was part of why it structurally drifted from the account's real
    equity in live mode -- see database/repository.py's get_risk_equity
    docstring for the broker-equity fix this complements. Recorded
    persistently (not just summed at poll time) so the total survives a
    restart without re-fetching the account's entire income history, and
    so `id` (Binance's own transaction id) makes re-polling an
    overlapping time window naturally idempotent -- ON CONFLICT DO
    NOTHING, never double-counted.

    income is signed exactly as Binance reports it: negative when this
    account paid funding, positive when it received funding -- summing
    this column directly onto equity (see
    TradingRepository.get_current_equity) is correct with no sign
    flipping needed.
    """
    __tablename__ = "funding_fee_events"

    # Binance's own income-record transaction id -- not autoincrement;
    # this IS the natural idempotency key for ON CONFLICT DO NOTHING.
    id = Column(BigInteger, primary_key=True)

    symbol = Column(String(20), index=True, nullable=False)
    income = Column(Float, nullable=False)
    income_time = Column(DateTime, index=True, nullable=False)

    created_at = Column(DateTime, default=utcnow)
