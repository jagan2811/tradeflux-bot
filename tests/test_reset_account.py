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


# --- Reset Account can't re-base the loss limit or lose history (N2 in
# SAFETY_AUDIT_2026-10-02_REVISED.md) ------------------------------------------------

import httpx
from sqlalchemy import text

from core.models.enums import OrderSide, OrderStatus, OrderType, PositionSide, PositionStatus
from core.time_utils import trading_day
from database.repository import TradingRepository


@pytest.mark.parametrize("mode, testnet, refused", [
    ("live", False, True), ("live", True, False), ("paper", False, False),
])
def test_reset_account_is_refused_on_a_real_account(monkeypatch, mode, testnet, refused):
    monkeypatch.setattr(reset.settings, "TRADING_MODE", mode)
    monkeypatch.setattr(reset.settings, "BINANCE_TESTNET", testnet)
    assert (reset.wipe_refusal() is not None) == refused


async def test_only_a_recorded_balance_reset_counts_on_the_demo_account(live, monkeypatch):
    monkeypatch.setattr(reset.settings, "BINANCE_TESTNET", True)
    assert await reset.balance_was_reset(LAST_TRADE) is False
    assert await reset.balance_was_reset(None) is False
    live.transfers = [{"time": to_epoch_ms(datetime(2026, 9, 27, 7, 51, 5)), "income": "5000"}]
    assert await reset.balance_was_reset(LAST_TRADE) is True

    monkeypatch.setattr(reset.settings, "BINANCE_TESTNET", False)
    assert await reset.balance_was_reset(LAST_TRADE) is False, "never on a real account"


async def test_paper_mode_clearing_the_ledger_is_the_balance_reset(monkeypatch):
    monkeypatch.setattr(reset.settings, "TRADING_MODE", "paper")
    assert await reset.balance_was_reset(None) is True


@pytest.fixture
async def today_baseline(db_session):
    """Sets today's loss baseline for a test (returns a reader); restores it after."""
    repo = TradingRepository(db_session)
    before = (await db_session.execute(text(
        "SELECT starting_equity FROM daily_equity_snapshots WHERE trading_day = :d"), {"d": trading_day()})).scalar()
    await repo.reset_daily_baseline(12345.0)

    async def read():
        db_session.expire_all()
        return (await db_session.execute(text(
            "SELECT starting_equity FROM daily_equity_snapshots WHERE trading_day = :d"), {"d": trading_day()})).scalar()

    yield read
    if before is None:
        await db_session.execute(text("DELETE FROM daily_equity_snapshots WHERE trading_day = :d"), {"d": trading_day()})
        await db_session.commit()
    else:
        await repo.reset_daily_baseline(before)


async def _some_history(db_session):
    repo = TradingRepository(db_session)
    position = await repo.create_position({
        "bot_id": 996, "strategy_id": "TEST_STRAT", "symbol": "RESETTESTUSDT", "side": PositionSide.LONG,
        "size": 1.0, "avg_entry_price": 100.0, "status": PositionStatus.CLOSED,
    })
    await repo.create_pending_order({
        "client_order_id": f"RESET_TEST_{position.id}", "bot_id": 996, "strategy_id": "TEST_STRAT",
        "symbol": "RESETTESTUSDT", "side": OrderSide.BUY, "order_type": OrderType.MARKET,
        "status": OrderStatus.FILLED, "price": 100.0, "quantity": 1.0, "position_id": position.id,
    })
    return position.id


async def _archived(db_session, source_table, position_id):
    key = "id" if source_table == "positions" else "position_id"
    return (await db_session.execute(text(
        f"SELECT COUNT(*) FROM ledger_archive WHERE source_table = :t AND (row->>'{key}')::int = :id"
    ), {"t": source_table, "id": position_id})).scalar()


async def test_clearing_archives_the_history_and_keeps_the_loss_baseline(db_session, today_baseline):
    position_id = await _some_history(db_session)

    await reset.archive_and_clear_ledger()

    assert await _archived(db_session, "positions", position_id) == 1
    assert await _archived(db_session, "order_executions", position_id) == 1
    assert (await db_session.execute(text("SELECT COUNT(*) FROM positions"))).scalar() == 0
    assert await today_baseline() == 12345.0, "clearing history never moves today's baseline"


async def test_the_baseline_moves_only_after_a_balance_reset(db_session, today_baseline, monkeypatch):
    await _some_history(db_session)
    monkeypatch.setattr(reset, "balance_was_reset", _returns(True))
    assert await reset.rebase_after_balance_reset(None) is None, "not while the ledger still has history"

    await reset.archive_and_clear_ledger()
    monkeypatch.setattr(reset, "balance_was_reset", _returns(False))
    assert await reset.rebase_after_balance_reset(None) is None
    assert await today_baseline() == 12345.0

    monkeypatch.setattr(reset, "balance_was_reset", _returns(True))
    equity = await reset.rebase_after_balance_reset(None)
    assert equity is not None and await today_baseline() == pytest.approx(equity)


def _returns(value):
    async def answer(_since):
        return value
    return answer


@pytest.fixture
async def api(monkeypatch):
    from apps.api import api_server
    monkeypatch.setattr(api_server.settings, "INTERNAL_API_KEY", "test-key")
    monkeypatch.setattr(api_server, "kill_switch_is_active", _returns_async(True))
    monkeypatch.setattr(api_server, "check_exchange_clear", _returns_async((True, 0, 0)))
    transport = httpx.ASGITransport(app=api_server.app, client=("127.0.0.1", 50000))
    async with httpx.AsyncClient(transport=transport, base_url="http://test", headers={"X-API-Key": "test-key"}) as c:
        yield c


def _returns_async(value):
    async def answer(*_args):
        return value
    return answer


async def test_the_api_refuses_reset_account_on_a_real_account(api, db_session, monkeypatch):
    monkeypatch.setattr(reset.settings, "TRADING_MODE", "live")
    monkeypatch.setattr(reset.settings, "BINANCE_TESTNET", False)
    position_id = await _some_history(db_session)

    response = await api.post("/api/system/reset-account/wipe", json={"confirm": "RESET"})

    assert response.status_code == 409 and "demo account only" in response.json()["detail"]
    assert await _archived(db_session, "positions", position_id) == 0
    assert (await db_session.execute(text("SELECT COUNT(*) FROM positions WHERE id = :id"), {"id": position_id})).scalar() == 1
    await db_session.execute(text("DELETE FROM order_executions WHERE bot_id = 996"))
    await db_session.execute(text("DELETE FROM positions WHERE bot_id = 996"))
    await db_session.commit()


async def test_the_api_wipe_keeps_the_baseline_without_a_balance_reset(api, db_session, today_baseline, monkeypatch):
    monkeypatch.setattr(reset, "balance_was_reset", _returns(False))
    position_id = await _some_history(db_session)

    response = await api.post("/api/system/reset-account/wipe", json={"confirm": "RESET"})

    body = response.json()
    assert response.status_code == 200 and body["baseline_rebased"] is False
    assert "still counts from today's starting balance" in body["message"]
    assert await _archived(db_session, "positions", position_id) == 1
    assert await today_baseline() == 12345.0


async def test_resume_rebases_before_its_loss_check_after_a_balance_reset(api, db_session, today_baseline, monkeypatch):
    await reset.archive_and_clear_ledger()
    monkeypatch.setattr(reset, "balance_was_reset", _returns(True))

    await api.post("/api/emergency-reset")           # refused here (no engine running), but after the re-base

    assert await today_baseline() != 12345.0
