"""
Reset Account's balance-reset detection (scripts/reset_local_state_after_exchange_reset.py):
the emergency stop already leaves Binance with no positions or orders, so
"exchange clear" alone can't tell whether the balance was actually reset --
a TRANSFER income event after the last local order is the signal.
"""
from datetime import datetime

import pytest

import scripts.reset_local_state_after_exchange_reset as reset
from core.time_utils import to_epoch_ms


class FakeClient:
    transfers = []

    async def start(self):
        pass

    async def stop(self):
        pass

    async def _request(self, method, endpoint, params, retryable=False):
        assert endpoint == "/fapi/v2/account"
        return {"assets": [
            {"asset": "USDT", "walletBalance": "5000.0"},
            {"asset": "USDC", "walletBalance": "5000.0"},
            {"asset": "BNB", "walletBalance": "0"},
        ]}

    async def get_total_margin_balance_usd(self):
        return 10000.0

    async def get_income_history(self, income_type, start_time_ms=None, limit=1000):
        assert income_type == "TRANSFER"
        return [t for t in self.transfers if start_time_ms is None or t["time"] >= start_time_ms]


@pytest.fixture
def live(monkeypatch):
    import execution.brokers.binance_rest as binance_rest
    monkeypatch.setattr(reset.settings, "TRADING_MODE", "live")
    monkeypatch.setattr(binance_rest, "BinanceRestClient", FakeClient)
    FakeClient.transfers = []
    return FakeClient


LAST_TRADE = datetime(2026, 9, 27, 7, 26, 35)


async def test_reset_detected_when_binance_recorded_a_transfer_after_the_last_trade(live):
    live.transfers = [{"time": to_epoch_ms(datetime(2026, 9, 27, 7, 51, 5)), "income": "5000"}]
    state = await reset.exchange_balance_state(LAST_TRADE)
    assert state["reset_detected"] is True
    assert state["balances"] == {"USDT": 5000.0, "USDC": 5000.0}
    assert state["equity_usd"] == 10000.0
    assert state["last_transfer_at"] == "2026-09-27T07:51:05Z"


async def test_no_reset_when_the_only_transfer_predates_the_last_trade(live):
    live.transfers = [{"time": to_epoch_ms(datetime(2026, 9, 26, 12, 0)), "income": "5000"}]
    state = await reset.exchange_balance_state(LAST_TRADE)
    assert state["reset_detected"] is False


async def test_unknown_without_local_history_to_compare_against(live):
    state = await reset.exchange_balance_state(None)
    assert state["reset_detected"] is None


async def test_paper_mode_reports_nothing(monkeypatch):
    monkeypatch.setattr(reset.settings, "TRADING_MODE", "paper")
    state = await reset.exchange_balance_state(LAST_TRADE)
    assert state == {"balances": {}, "equity_usd": None, "reset_detected": None, "last_transfer_at": None}


async def test_funding_poll_never_resumes_before_the_last_reset(db_session):
    """After a wipe the funding table is empty; the poll must start at the
    reset, not re-import the old account's whole funding history."""
    from datetime import timedelta
    from sqlalchemy import text
    from core.time_utils import utcnow
    from database.repository import TradingRepository

    repo = TradingRepository(db_session)
    key = TradingRepository.LEDGER_RESET_KEY
    original = (await db_session.execute(text("SELECT value FROM system_settings WHERE key = :k"), {"k": key})).scalar()
    latest = await repo.get_latest_funding_event_time()

    async def set_reset(dt):
        await db_session.execute(text("""
            INSERT INTO system_settings (key, value) VALUES (:k, :v)
            ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value
        """), {"k": key, "v": dt.timestamp() if dt.tzinfo else (dt - datetime(1970, 1, 1)).total_seconds()})
        await db_session.commit()

    try:
        future = utcnow() + timedelta(days=1)
        await set_reset(future)
        start = await repo.get_funding_poll_start()
        assert abs((start - future).total_seconds()) < 1        # reset later than any event wins

        if latest is not None:
            await set_reset(latest - timedelta(days=30))
            assert await repo.get_funding_poll_start() == latest   # newer recorded events win
    finally:
        if original is None:
            await db_session.execute(text("DELETE FROM system_settings WHERE key = :k"), {"k": key})
        else:
            await db_session.execute(text("UPDATE system_settings SET value = :v WHERE key = :k"), {"k": key, "v": original})
        await db_session.commit()
