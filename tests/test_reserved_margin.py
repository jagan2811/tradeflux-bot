"""
Reserved margin (risk/reserved_margin.py): Max Concurrent Trades and Max
Margin Utilization split into Default + two reserves. Switching a reserve off
lowers the limits new entries are checked against -- e.g. 50 -> 40 -> 30 --
and never closes anything: with more trades open than the new limit, entries
stay paused until positions close at their own targets and the count is below
it (50 -> ... -> 40 -> 39, then one entry may open).
"""
import asyncio
from types import SimpleNamespace

import httpx
import pytest
from sqlalchemy import text

from apps.worker.trading_engine import TradingEngine
from core.config.settings import settings
from core.exceptions import RiskViolationError
from risk import reserved_margin
from risk.limits import RiskEngine
from risk.reserved_margin import ReservedMargin, shares_problem, trade_cap
from tests.test_order_manager_integration import (  # noqa: F401  (om is a fixture)
    _drain, _entry, _hold_fills, _preload_open_positions, om,
)

ALL_ON = ReservedMargin()
R1_OFF = ReservedMargin(enabled_1=False)
BOTH_OFF = ReservedMargin(enabled_1=False, enabled_2=False)


# --- The split ------------------------------------------------------------------

@pytest.mark.parametrize("reserves, trades, margin", [
    (ALL_ON, 50, 0.05), (R1_OFF, 40, 0.04), (ReservedMargin(enabled_2=False), 40, 0.04), (BOTH_OFF, 30, 0.03),
])
def test_the_spec_example_50_trades_5pct(reserves, trades, margin):
    assert trade_cap(50, reserves.active_share) == trades
    assert 0.05 * reserves.active_share == pytest.approx(margin)


def test_capacity_follows_max_concurrent_trades_rather_than_being_fixed_for_50():
    assert [trade_cap(45, r.active_share) for r in (ALL_ON, R1_OFF, BOTH_OFF)] == [45, 36, 27]
    assert [trade_cap(10, r.active_share) for r in (ALL_ON, R1_OFF, BOTH_OFF)] == [10, 8, 6]


def test_the_split_is_configurable():
    custom = ReservedMargin(share_1=0.30, share_2=0.10, enabled_1=False)
    assert custom.default_share == pytest.approx(0.60)
    assert trade_cap(50, custom.active_share) == 35        # 60% + 10%


def test_the_portions_add_up_to_the_limits():
    rows = ALL_ON.portions(50, 0.05)
    assert [r["trades"] for r in rows] == [30, 10, 10]
    assert [round(r["margin_pct"], 4) for r in rows] == [0.03, 0.01, 0.01]
    odd = ReservedMargin(share_1=0.25, share_2=0.15).portions(7, 0.05)
    assert sum(r["trades"] for r in odd) == 7


def test_at_least_one_trade_and_split_bounds():
    assert trade_cap(1, BOTH_OFF.active_share) == 1
    assert shares_problem(0.2, 0.2) is None
    assert shares_problem(0.45, 0.0)                       # a reserve over 40%
    assert shares_problem(0.4, 0.4) is None                # default at exactly its 20% minimum
    assert shares_problem(-0.1, 0.2)


# --- The entry check --------------------------------------------------------------

def _limits(share=1.0):
    limits = RiskEngine(max_notional_per_order_pct=1e6, max_concurrent_positions=50,
                        max_aggregate_notional_pct=0.05, max_daily_drawdown_pct=1e6)
    limits.reserve_share = share
    return limits


def test_entries_stop_at_the_reduced_limit_and_resume_below_it():
    limits = _limits(R1_OFF.active_share)                  # 40
    for open_count in (50, 45, 41, 40):
        with pytest.raises(RiskViolationError, match=r"\d+/40 open or pending; 40 of 50 with a reserved margin off"):
            limits.validate_portfolio_exposure(open_count, 0.0, 10.0, 10_000.0)
    assert limits.validate_portfolio_exposure(39, 0.0, 10.0, 10_000.0)


def test_the_margin_cap_shrinks_with_the_reserves():
    # 5% of $10,000 at the 20x reference leverage = $10,000 notional; 3% = $6,000.
    limits = _limits(BOTH_OFF.active_share)
    limits.validate_portfolio_exposure(0, 5_900.0, 100.0, 10_000.0)
    with pytest.raises(RiskViolationError, match="reserved margin off"):
        limits.validate_portfolio_exposure(0, 5_950.0, 100.0, 10_000.0)


def test_with_both_reserves_on_nothing_changes():
    limits = _limits()
    assert limits.active_trade_cap() == 50 and limits.active_margin_pct() == 0.05
    with pytest.raises(RiskViolationError, match=r"50/50 open or pending\); new entry"):
        limits.validate_portfolio_exposure(50, 0.0, 10.0, 10_000.0)


# --- Real entries through the order manager ----------------------------------------
# The om fixture's limit is 4 concurrent trades; reserve 1 off (share 0.8) -> 3.

async def test_reduction_mode_blocks_entries_until_below_the_new_limit(om, monkeypatch):
    release = _hold_fills(om, monkeypatch)
    om.risk_manager.limits.reserve_share = R1_OFF.active_share
    _preload_open_positions(om, 4)                         # 4 open, limit now 3: reducing

    blocked = await om.submit_entry(_entry("ZZRSV0USDT"))
    assert "3 of 4 with a reserved margin off" in blocked.blocked_reason
    # Nothing was closed to make room.
    assert om.position_store.open_count() == 4

    om.position_store._cache.pop((999, "ZZOPEN3USDT"))     # a position closes at its target: 3 open
    assert (await om.submit_entry(_entry("ZZRSV1USDT"))).blocked_reason  # 3 is not below 3

    om.position_store._cache.pop((999, "ZZOPEN2USDT"))     # 2 open
    assert (await om.submit_entry(_entry("ZZRSV2USDT"))).client_order_id
    assert om.position_store.committed_count() == 3
    assert (await om.submit_entry(_entry("ZZRSV3USDT"))).blocked_reason
    release.set()
    await _drain(om.broker)


async def test_simultaneous_entries_cannot_overshoot_the_reduced_limit(om, monkeypatch):
    release = _hold_fills(om, monkeypatch)
    om.risk_manager.limits.reserve_share = R1_OFF.active_share    # limit 3
    _preload_open_positions(om, 1)

    outcomes = await asyncio.gather(*(om.submit_entry(_entry(f"ZZRSVG{i}USDT")) for i in range(6)))

    assert sum(1 for o in outcomes if o.client_order_id) == 2       # 1 open + 2 pending = 3
    assert om.position_store.committed_count() == 3
    release.set()
    await _drain(om.broker)


async def test_a_rejected_entry_frees_its_slot_under_the_reduced_limit(om, monkeypatch):
    om.risk_manager.limits.reserve_share = R1_OFF.active_share    # limit 3
    _preload_open_positions(om, 2)
    real_place = om.broker.place_order
    calls = {"n": 0}

    async def reject_first(*args, **kwargs):
        calls["n"] += 1
        if calls["n"] == 1:
            from core.exceptions import OrderRejectedError
            raise OrderRejectedError("rejected by the exchange")
        return await real_place(*args, **kwargs)

    monkeypatch.setattr(om.broker, "place_order", reject_first)
    first = await om.submit_entry(_entry("ZZRSVR0USDT"))
    assert not first.client_order_id or om.position_store.committed_count() == 2
    second = await om.submit_entry(_entry("ZZRSVR1USDT"))
    assert second.client_order_id
    await _drain(om.broker)


# --- Saved settings and the engine ------------------------------------------------------

KEYS = ("reserve_margin_1_share", "reserve_margin_2_share")
FLAGS = ("reserve_margin_1_enabled", "reserve_margin_2_enabled")


@pytest.fixture
async def saved(db_session):
    before_s = (await db_session.execute(text("SELECT key, value FROM system_settings WHERE key = ANY(:k)"),
                                         {"k": list(KEYS) + ["max_concurrent_positions"]})).fetchall()
    before_f = (await db_session.execute(text("SELECT key, value FROM system_flags WHERE key = ANY(:k)"),
                                         {"k": list(FLAGS)})).fetchall()

    async def clear():
        await db_session.execute(text("DELETE FROM system_settings WHERE key = ANY(:k)"), {"k": list(KEYS)})
        await db_session.execute(text("DELETE FROM system_flags WHERE key = ANY(:k)"), {"k": list(FLAGS)})
        await db_session.execute(text("DELETE FROM positions WHERE bot_id = 990701"))
        await db_session.commit()

    await clear()
    yield db_session
    await clear()
    await db_session.execute(text("DELETE FROM system_settings WHERE key = 'max_concurrent_positions'"))
    for k, v in before_s:
        await db_session.execute(text("INSERT INTO system_settings (key, value) VALUES (:k, :v) "
                                      "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value"), {"k": k, "v": v})
    for k, v in before_f:
        await db_session.execute(text("INSERT INTO system_flags (key, value) VALUES (:k, :v)"), {"k": k, "v": v})
    await db_session.commit()


async def test_no_saved_rows_means_both_reserves_on_as_before(saved):
    assert await reserved_margin.read(saved) == ALL_ON


async def test_saved_settings_are_read_back(saved):
    await reserved_margin.save(saved, share_1=0.3, enabled_2=False)
    await saved.commit()
    assert await reserved_margin.read(saved) == ReservedMargin(share_1=0.3, share_2=0.2, enabled_2=False)


async def test_an_out_of_range_saved_split_falls_back_to_the_default_split(saved):
    await reserved_margin.save(saved, share_1=0.5, share_2=0.45)
    await saved.commit()
    got = await reserved_margin.read(saved)
    assert (got.share_1, got.share_2) == (0.2, 0.2)


def _engine():
    engine = SimpleNamespace(risk_manager=SimpleNamespace(limits=_limits()))
    engine.load = lambda: TradingEngine._load_reserved_margin(engine)
    return engine


async def test_the_engine_applies_the_saved_reserves_and_after_a_restart(saved):
    await reserved_margin.save(saved, enabled_1=False)
    await saved.commit()
    engine = _engine()
    await engine.load()
    assert engine.risk_manager.limits.active_trade_cap() == 40

    restarted = _engine()                                  # a fresh engine reads the same rows
    await restarted.load()
    assert restarted.risk_manager.limits.active_trade_cap() == 40


async def test_a_failed_read_keeps_the_last_reserves(saved, monkeypatch):
    engine = _engine()
    engine.risk_manager.limits.reserve_share = R1_OFF.active_share

    async def broken(session):
        raise RuntimeError("database down")

    monkeypatch.setattr(reserved_margin, "read", broken)
    await engine.load()
    assert engine.risk_manager.limits.active_trade_cap() == 40


# --- API ----------------------------------------------------------------------------

async def _api(monkeypatch, method, json=None, key="test-key"):
    from apps.api.api_server import app
    monkeypatch.setattr(settings, "INTERNAL_API_KEY", "test-key")
    transport = httpx.ASGITransport(app=app, client=("127.0.0.1", 50000))
    async with httpx.AsyncClient(transport=transport, base_url="http://test", headers={"X-API-Key": key}) as c:
        if method == "GET":
            return await c.get("/api/settings/reserved-margin")
        return await c.post("/api/settings/reserved-margin", json=json)


async def _set_max_concurrent(session, n):
    await session.execute(text("INSERT INTO system_settings (key, value) VALUES ('max_concurrent_positions', :n) "
                               "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value"), {"n": n})
    await session.commit()


async def test_api_shows_the_portions_and_capacity(saved, monkeypatch):
    await _set_max_concurrent(saved, 50)
    body = (await _api(monkeypatch, "GET")).json()
    assert [p["trades"] for p in body["portions"]] == [30, 10, 10]
    assert body["trade_cap"] == 50 and body["active_share"] == pytest.approx(1.0)


async def test_api_switches_a_reserve_off_and_reports_reduction(saved, monkeypatch):
    await _set_max_concurrent(saved, 10)
    for i in range(8):                                     # at least 8 open
        await saved.execute(text("""
            INSERT INTO positions (bot_id, strategy_id, symbol, side, size, avg_entry_price, status, opened_at, realized_pnl, commission_paid)
            VALUES (990701, 'RSV_TEST', :s, 'LONG', 1, 100, 'OPEN', NOW(), 0, 0)
        """), {"s": f"ZZRSVAPI{i}USDT"})
    await saved.commit()

    body = (await _api(monkeypatch, "POST", {"reserve_1_enabled": False, "reserve_2_enabled": False})).json()
    assert body["trade_cap"] == 6 and body["in_use"] >= 8
    assert body["reducing"] is True and body["entries_paused"] is True
    assert [p["enabled"] for p in body["portions"]] == [True, False, False]
    # Nothing was closed.
    open_now = (await saved.execute(text("SELECT COUNT(*) FROM positions WHERE bot_id = 990701 AND status = 'OPEN'"))).scalar()
    assert open_now == 8


async def test_api_refuses_a_bad_split_and_a_missing_key(saved, monkeypatch):
    bad = await _api(monkeypatch, "POST", {"reserve_1_share": 0.4, "reserve_2_share": 0.45})
    assert bad.status_code == 400 and "0-40%" in bad.json()["detail"]
    assert (await _api(monkeypatch, "POST", {"reserve_1_enabled": False}, key="wrong")).status_code == 401
    assert await reserved_margin.read(saved) == ALL_ON     # nothing saved
