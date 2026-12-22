"""
Reserved margin (risk/reserved_margin.py): Max Concurrent Trades and Max
Margin Utilization split into Default + four reserves. Switching a reserve
off lowers the limits new entries are checked against -- e.g. 50 -> 40 -> 30
-> 20 -> 10 -- and never closes anything: with more trades open than the new
limit, entries stay paused until positions close at their own targets and the
count is below it (50 -> ... -> 40 -> 39, then one entry may open).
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

def reserves(*on, shares=(0.2, 0.2, 0.2, 0.2)):
    """The reserves whose numbers are given are on, the others off."""
    return ReservedMargin(shares, tuple(n in on for n in (1, 2, 3, 4)))


ALL_ON = ReservedMargin()
R1_OFF = reserves(2, 3, 4)
TWO_OFF = reserves(1, 2)
ALL_OFF = reserves()


# --- The split ------------------------------------------------------------------

@pytest.mark.parametrize("split, trades, margin", [
    (ALL_ON, 50, 0.05), (R1_OFF, 40, 0.04), (reserves(1, 2, 3), 40, 0.04),
    (TWO_OFF, 30, 0.03), (reserves(3), 20, 0.02), (ALL_OFF, 10, 0.01),
])
def test_five_equal_portions_of_50_trades_5pct(split, trades, margin):
    assert trade_cap(50, split.active_share) == trades
    assert 0.05 * split.active_share == pytest.approx(margin)


def test_every_combination_of_switches_gives_ten_trades_per_portion():
    for mask in range(16):
        on = [n for n in (1, 2, 3, 4) if mask & (1 << (n - 1))]
        assert trade_cap(50, reserves(*on).active_share) == 10 + 10 * len(on), on


def test_capacity_follows_max_concurrent_trades_rather_than_being_fixed_for_50():
    assert [trade_cap(45, r.active_share) for r in (ALL_ON, R1_OFF, TWO_OFF, ALL_OFF)] == [45, 36, 27, 9]
    assert [trade_cap(10, r.active_share) for r in (ALL_ON, R1_OFF, TWO_OFF, ALL_OFF)] == [10, 8, 6, 2]


def test_the_split_is_configurable():
    custom = reserves(2, 3, 4, shares=(0.30, 0.10, 0.05, 0.05))
    assert custom.default_share == pytest.approx(0.50)
    assert trade_cap(50, custom.active_share) == 35        # all but the 30%


def test_the_portions_add_up_to_the_limits():
    rows = ALL_ON.portions(50, 0.05)
    assert [r["key"] for r in rows] == ["default", "reserve_1", "reserve_2", "reserve_3", "reserve_4"]
    assert [r["label"] for r in rows][-2:] == ["Reserved margin 3", "Reserved margin 4"]
    assert [r["trades"] for r in rows] == [10, 10, 10, 10, 10]
    assert [round(r["margin_pct"], 4) for r in rows] == [0.01] * 5
    for total in (1, 3, 7, 13, 50):
        odd = ReservedMargin((0.25, 0.15, 0.10, 0.05)).portions(total, 0.05)
        assert sum(r["trades"] for r in odd) == total and all(r["trades"] >= 0 for r in odd)


def test_at_least_one_trade_and_split_bounds():
    assert trade_cap(1, ALL_OFF.active_share) == 1
    assert shares_problem((0.2, 0.2, 0.2, 0.2)) is None     # default at exactly its 20% minimum
    assert shares_problem((0.4, 0.4, 0.0, 0.0)) is None
    assert "margin 3 must be 0-40%" in shares_problem((0.0, 0.0, 0.45, 0.0))
    assert "at least 20%" in shares_problem((0.2, 0.2, 0.2, 0.25))
    assert shares_problem((0.2, -0.1, 0.2, 0.2))


# --- The entry check --------------------------------------------------------------

def _limits(share=1.0):
    limits = RiskEngine(max_notional_per_order_pct=1e6, max_concurrent_positions=50,
                        max_aggregate_notional_pct=0.02, max_daily_drawdown_pct=1e6)
    limits.reserve_share = share
    return limits


def test_entries_stop_at_the_reduced_limit_and_resume_below_it():
    limits = _limits(R1_OFF.active_share)                  # 40
    for open_count in (50, 45, 41, 40):
        with pytest.raises(RiskViolationError, match=r"\d+/40 open or pending; 40 of 50 with a reserved margin off"):
            limits.validate_portfolio_exposure(open_count, 0.0, 10.0, 10_000.0)
    assert limits.validate_portfolio_exposure(39, 0.0, 10.0, 10_000.0)


def test_the_margin_cap_shrinks_with_the_reserves():
    # 2% of $10,000 at the 50x reference leverage = $10,000 notional; 1.2% = $6,000.
    limits = _limits(TWO_OFF.active_share)
    limits.validate_portfolio_exposure(0, 5_900.0, 100.0, 10_000.0)
    with pytest.raises(RiskViolationError, match="reserved margin off"):
        limits.validate_portfolio_exposure(0, 5_950.0, 100.0, 10_000.0)


def test_with_all_reserves_on_nothing_changes():
    assert ALL_ON.active_share == 1.0
    limits = _limits(ALL_ON.active_share)
    assert limits.active_trade_cap() == 50 and limits.active_margin_pct() == 0.02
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

KEYS = reserved_margin.SHARE_KEYS
FLAGS = reserved_margin.ENABLED_KEYS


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


async def test_no_saved_rows_means_every_reserve_on(saved):
    assert await reserved_margin.read(saved) == ALL_ON


async def test_saved_settings_are_read_back(saved):
    await reserved_margin.save(saved, shares=(0.3, 0.1, 0.1, 0.2), enabled={2: False, 4: False})
    await saved.commit()
    assert await reserved_margin.read(saved) == reserves(1, 3, shares=(0.3, 0.1, 0.1, 0.2))


async def test_an_out_of_range_saved_split_falls_back_to_the_default_split(saved):
    await reserved_margin.save(saved, shares=(0.5, 0.3, 0.1, 0.1))
    await saved.commit()
    assert (await reserved_margin.read(saved)).shares == (0.2, 0.2, 0.2, 0.2)


@pytest.mark.parametrize("old_1, old_2, expected", [
    (0.2, 0.2, (0.2, 0.2, 0.2, 0.2)),
    (0.1, 0.1, (0.1, 0.1, 0.2, 0.2)),
    (0.4, 0.3, (0.4, 0.3, 0.1, 0.0)),                      # Default keeps its 20%
    (0.4, 0.4, (0.4, 0.4, 0.0, 0.0)),
])
@pytest.mark.parametrize("on_1", [True, False])
@pytest.mark.parametrize("on_2", [True, False])
async def test_upgrading_a_two_reserve_setup_keeps_its_limit(saved, old_1, old_2, expected, on_1, on_2):
    """Rows saved when there were two reserves: 3 and 4 come out of Default,
    switched on, so the limit in use is what it was."""
    await reserved_margin.save(saved, shares=(old_1, old_2), enabled={1: on_1, 2: on_2})
    await saved.commit()
    got = await reserved_margin.read(saved)
    assert got.shares == pytest.approx(expected)
    assert got.enabled == (on_1, on_2, True, True)
    before = 1.0 - (0 if on_1 else old_1) - (0 if on_2 else old_2)
    assert trade_cap(50, got.active_share) == trade_cap(50, before)


def _engine():
    engine = SimpleNamespace(risk_manager=SimpleNamespace(limits=_limits()))
    engine.load = lambda: TradingEngine._load_reserved_margin(engine)
    return engine


async def test_the_engine_applies_the_saved_reserves_and_after_a_restart(saved):
    await reserved_margin.save(saved, enabled={1: False})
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
    assert [p["trades"] for p in body["portions"]] == [10, 10, 10, 10, 10]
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
    assert [p["enabled"] for p in body["portions"]] == [True, False, False, True, True]
    # Nothing was closed.
    open_now = (await saved.execute(text("SELECT COUNT(*) FROM positions WHERE bot_id = 990701 AND status = 'OPEN'"))).scalar()
    assert open_now == 8


async def test_api_switches_each_reserve_on_its_own(saved, monkeypatch):
    await _set_max_concurrent(saved, 50)
    for n in (1, 2, 3, 4):
        body = (await _api(monkeypatch, "POST", {f"reserve_{n}_enabled": False})).json()
        assert body["trade_cap"] == 40
        assert [p["key"] for p in body["portions"] if not p["enabled"]] == [f"reserve_{n}"]
        body = (await _api(monkeypatch, "POST", {f"reserve_{n}_enabled": True})).json()
        assert body["trade_cap"] == 50


async def test_api_changing_one_share_leaves_the_other_reserves_alone(saved, monkeypatch):
    """Only reserves 1 and 2 saved (an old setup, 3 and 4 filled in): changing
    one must not resize the ones without their own row."""
    await _set_max_concurrent(saved, 50)
    await reserved_margin.save(saved, shares=(0.4, 0.3))
    await saved.commit()
    body = (await _api(monkeypatch, "POST", {"reserve_2_share": 0.1})).json()
    assert [round(p["share"], 4) for p in body["portions"]] == [0.4, 0.4, 0.1, 0.1, 0.0]
    body = (await _api(monkeypatch, "POST", {"reserve_4_share": 0.2})).json()
    assert [round(p["share"], 4) for p in body["portions"]] == [0.2, 0.4, 0.1, 0.1, 0.2]


async def test_api_refuses_a_bad_split_and_a_missing_key(saved, monkeypatch):
    over = await _api(monkeypatch, "POST", {"reserve_3_share": 0.45})
    assert over.status_code == 400 and "0-40%" in over.json()["detail"]
    squeezed = await _api(monkeypatch, "POST", {"reserve_4_share": 0.25})
    assert squeezed.status_code == 400 and "at least 20%" in squeezed.json()["detail"]
    assert (await _api(monkeypatch, "POST", {"reserve_1_enabled": False}, key="wrong")).status_code == 401
    assert await reserved_margin.read(saved) == ALL_ON     # nothing saved
