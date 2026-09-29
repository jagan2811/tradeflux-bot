"""
Positions Binance holds that the bot has no record of (Batch 9, H4 in the
2026-09-29 audit): found by the engine's position check after two sightings,
recorded, alerted once, counted toward the portfolio limits, entries on the
coin blocked, closed only on request -- and cleared once Binance no longer
shows them. Runs against the test database.
"""
from types import SimpleNamespace

import httpx
import pytest
from sqlalchemy import text

import apps.worker.trading_engine as trading_engine
from apps.worker.trading_engine import TradingEngine
from core.config.settings import settings
from execution.oms.position_store import PositionStore, PositionSnapshot
from tests.test_order_manager_integration import _entry, om  # noqa: F401  (om is a fixture)

SYM = "ZZUNTRACKEDUSDT"


def _binance(symbol=SYM, qty=-500.0, entry="0.25"):
    return {"symbol": symbol, "positionAmt": str(qty), "entryPrice": entry}


def _engine(store=None, broker=None, kill_switch=None):
    engine = SimpleNamespace(
        position_store=store or PositionStore(), _untracked_streaks={},
        _UNTRACKED_CONFIRM_CHECKS=TradingEngine._UNTRACKED_CONFIRM_CHECKS,
        broker=broker, kill_switch=kill_switch,
    )
    engine.check = lambda positions: TradingEngine._check_untracked_positions(engine, positions)
    engine.process_closes = lambda: TradingEngine._process_untracked_close_requests(engine)
    return engine


@pytest.fixture
async def clean(db_session, monkeypatch):
    alerts = []

    async def capture(title, message, level="critical"):
        alerts.append(title)

    monkeypatch.setattr(trading_engine, "send_alert", capture)
    await db_session.execute(text("DELETE FROM untracked_positions"))
    await db_session.commit()
    yield db_session, alerts
    await db_session.execute(text("DELETE FROM untracked_positions"))
    await db_session.commit()


async def _rows(session):
    return {r[0]: r[1] for r in (await session.execute(text("SELECT symbol, quantity FROM untracked_positions"))).fetchall()}


# --- Detection ------------------------------------------------------------------

async def test_an_untracked_position_is_reported_after_two_checks_and_cleared_when_gone(clean):
    session, alerts = clean
    engine = _engine()

    await engine.check([_binance()])
    assert await _rows(session) == {} and alerts == [], "one sighting could be a fill still on its way"

    await engine.check([_binance()])
    assert await _rows(session) == {SYM: -500.0}
    assert alerts == [f"Untracked position on Binance: {SYM}"]
    assert engine.position_store.external_positions == {SYM: (-500.0, 0.25)}

    await engine.check([_binance()])
    assert len(alerts) == 1, "reported once, not on every check"

    await engine.check([])                          # closed on Binance
    assert await _rows(session) == {}
    assert alerts[-1] == f"Untracked position resolved: {SYM}"
    assert engine.position_store.external_positions == {}


async def test_positions_the_bot_tracks_or_is_still_entering_are_not_reported(clean):
    session, alerts = clean
    store = PositionStore()
    store._cache[(1, "ZZTRACKEDUSDT")] = PositionSnapshot(
        id=1, bot_id=1, strategy_id="S", symbol="ZZTRACKEDUSDT", side="LONG", size=1.0,
        avg_entry_price=1.0, take_profit_price=None, stop_loss_price=None,
    )
    store.mark_pending(2, "ZZENTERINGUSDT", "cid-entering", notional=10.0)
    engine = _engine(store)

    for _ in range(3):
        await engine.check([_binance("ZZTRACKEDUSDT", 1.0), _binance("ZZENTERINGUSDT", 2.0)])

    assert await _rows(session) == {} and alerts == []


async def test_a_recorded_position_stays_reported_across_an_engine_restart(clean):
    session, alerts = clean
    first = _engine()
    await first.check([_binance()])
    await first.check([_binance()])
    alerts.clear()

    restarted = _engine()                           # fresh streaks, same database
    await restarted.check([_binance()])

    assert await _rows(session) == {SYM: -500.0}
    assert alerts == [], "no duplicate alert and no false 'resolved' after a restart"
    assert SYM in restarted.position_store.external_positions


# --- Limits and entries ------------------------------------------------------------

def test_untracked_positions_count_toward_the_portfolio_limits():
    store = PositionStore()
    store.external_positions = {SYM: (-500.0, 0.25)}
    assert store.committed_count() == 1
    assert store.committed_notional({SYM: 0.30}) == pytest.approx(150.0)     # marked to market
    assert store.committed_notional({}) == pytest.approx(125.0)             # entry price as fallback


async def test_no_entries_on_a_coin_with_an_untracked_position(om, monkeypatch):
    sent = []
    real_place = om.broker.place_order

    async def spy(*args, **kwargs):
        sent.append(kwargs.get("client_order_id"))
        return await real_place(*args, **kwargs)

    monkeypatch.setattr(om.broker, "place_order", spy)
    om.position_store.external_positions = {"ZZEXP2USDT": (3.0, 100.0)}

    outcome = await om.submit_entry(_entry("ZZEXP2USDT"))

    assert outcome.blocked_reason == "untracked Binance position on this coin"
    assert sent == []


# --- Closing on request ----------------------------------------------------------

class _Broker:
    def __init__(self, positions):
        self.positions = positions

    async def get_positions(self):
        return self.positions


class _KillSwitch:
    def __init__(self, fail=False):
        self.closed, self.fail = [], fail

    async def close_untracked_position(self, symbol, qty):
        if self.fail:
            raise RuntimeError("-2022 ReduceOnly Order is rejected.")
        self.closed.append((symbol, qty))


async def _record_untracked(session, close_requested=True):
    await session.execute(text("""
        INSERT INTO untracked_positions (symbol, quantity, entry_price, first_seen_at, last_seen_at, close_requested)
        VALUES (:s, -500, 0.25, NOW(), NOW(), :c)
    """), {"s": SYM, "c": close_requested})
    await session.commit()


async def test_a_close_request_closes_the_position_at_market(clean):
    session, _ = clean
    await _record_untracked(session)
    kill_switch = _KillSwitch()
    engine = _engine(broker=_Broker([_binance(qty=-480.0)]), kill_switch=kill_switch)

    await engine.process_closes()

    assert kill_switch.closed == [(SYM, -480.0)], "sized from Binance's current position"
    row = (await session.execute(text("SELECT close_requested, close_error FROM untracked_positions"))).fetchone()
    assert tuple(row) == (False, None)


async def test_a_refused_close_is_reported_on_the_row(clean):
    session, _ = clean
    await _record_untracked(session)
    engine = _engine(broker=_Broker([_binance()]), kill_switch=_KillSwitch(fail=True))

    await engine.process_closes()

    row = (await session.execute(text("SELECT close_requested, close_error FROM untracked_positions"))).fetchone()
    assert row[0] is False and "Binance refused the close" in row[1]


# --- API ---------------------------------------------------------------------------

async def test_api_lists_untracked_positions_and_accepts_a_close(clean, monkeypatch):
    session, _ = clean
    from apps.api.api_server import app

    await _record_untracked(session, close_requested=False)
    monkeypatch.setattr(settings, "INTERNAL_API_KEY", "test-key")
    transport = httpx.ASGITransport(app=app, client=("127.0.0.1", 50000))
    async with httpx.AsyncClient(transport=transport, base_url="http://test", headers={"X-API-Key": "test-key"}) as api:
        [row] = (await api.get("/api/untracked-positions")).json()
        assert (row["symbol"], row["side"], row["quantity"]) == (SYM, "SHORT", 500.0)

        res = await api.post(f"/api/untracked-positions/{SYM}/close")
        assert res.status_code == 200
        assert (await session.execute(text("SELECT close_requested FROM untracked_positions"))).scalar() is True

        assert (await api.post("/api/untracked-positions/ZZNOPEUSDT/close")).status_code == 404
