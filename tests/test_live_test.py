"""
The live test card (analytics/live_test.py, /api/live-test): every trade
opened in the period counts, open ones at today's price; the verdict waits
for 200 trades.
"""
from datetime import date, timedelta

import httpx
import pytest
from sqlalchemy import text

from analytics import live_test


def _trade(closed=True, size=1.0, entry=100.0, realized=0.5, fee=0.04, unrealized=None, day=date(2026, 10, 2),
           tp=True, entry_slip=0.0, tp_slip=0.0, exit_fees=0.02):
    return {"closed": closed, "size": size, "entry": entry, "realized_pnl": realized, "entry_fee": fee,
            "exit_fees": exit_fees, "unrealized": unrealized, "opened_day": day, "tp_filled": tp,
            "entry_slippage_pct": entry_slip, "tp_slippage_pct": tp_slip if tp else None}


def test_open_trades_count_at_todays_price_so_winners_alone_dont_flatter():
    trades = [_trade(), _trade(), _trade(closed=False, realized=0.0, unrealized=-3.0, tp=False)]
    s = live_test.period_stats(trades)
    assert s["trades"] == 3 and s["closed_trades"] == 2 and s["open_trades"] == 1
    # (0.46 + 0.46 - 3.04) / 3 trades of $100
    assert s["per_trade_pct"] == pytest.approx((0.46 + 0.46 - 3.04) / 3)
    assert s["closed_net"] == pytest.approx(0.92) and s["open_net"] == pytest.approx(-3.04)
    assert s["tp_hit_pct"] == pytest.approx(200 / 3)
    assert s["fees_pct"] == pytest.approx(0.06)                    # closed trades' fees over their size


def test_an_open_trade_without_a_price_is_left_out_of_the_average():
    s = live_test.period_stats([_trade(), _trade(closed=False, unrealized=None, tp=False)])
    assert s["per_trade_pct"] == pytest.approx(0.46) and s["trades"] == 2


def test_the_range_resamples_whole_days():
    one_day = live_test.period_stats([_trade(), _trade(realized=-1.0)])
    assert one_day["per_trade_ci"] is None                         # one day can't give a range
    days = [_trade(day=date(2026, 10, 1) + timedelta(days=i), realized=r) for i, r in enumerate([0.5, 0.1, 0.3, -0.2])]
    lo, hi = live_test.period_stats(days)["per_trade_ci"]
    assert lo < live_test.period_stats(days)["per_trade_pct"] < hi


def test_slippage_is_averaged_as_a_cost():
    s = live_test.period_stats([_trade(entry_slip=0.1, tp_slip=0.14), _trade(entry_slip=0.0, tp_slip=0.0, tp=False)])
    assert s["entry_slippage_pct"] == pytest.approx(0.05) and s["tp_slippage_pct"] == pytest.approx(0.14)


def test_backtest_stats_count_open_trades_at_their_final_mark():
    trades = [
        {"qty": 1.0, "entry_price": 100.0, "net_pnl": 0.5, "entry_fee": 0.02, "exit_fee": 0.02, "exit_reason": "take_profit", "entry_day": 1},
        {"qty": 1.0, "entry_price": 100.0, "net_pnl": -2.0, "entry_fee": 0.02, "exit_fee": 0.0, "exit_reason": "open", "entry_day": 2},
    ]
    s = live_test.backtest_stats(trades, close_all_days=0, days=365)
    assert s["per_trade_pct"] == pytest.approx(-0.75) and s["tp_hit_pct"] == 50.0
    assert s["fees_pct"] == pytest.approx(0.04)


@pytest.mark.parametrize("trades,ci,backtest,expected", [
    (150, [0.1, 0.3], 0.1, "too_early"),
    (200, [0.01, 0.3], 0.1, "proven"),
    (200, [-0.4, 0.05], 0.1, "behind"),
    (250, [-0.2, 0.3], 0.1, "on_track"),
])
def test_verdict(trades, ci, backtest, expected):
    assert live_test.verdict({"trades": trades, "per_trade_ci": ci}, backtest) == expected


# --- API ---------------------------------------------------------------------------------

_KEYS = ("live_test_started_at", "live_test_backtest_run", "live_test_limit_entries", "live_test_limit_tp",
         "live_test_cap_pct", "live_test_confidence")


async def test_starting_the_test_records_its_settings_and_compares_with_the_backtest(db_session, monkeypatch):
    from apps.api.api_server import app
    from core.config.settings import settings
    monkeypatch.setattr(settings, "INTERNAL_API_KEY", "test-key")
    run_id = (await db_session.execute(text("""
        INSERT INTO backtest_runs (name, strategy_id, config, symbols, source, start_at, end_at, status, metrics)
        VALUES ('live test reference', 'GOAL_HUNTER_V1', '{}'::jsonb, '[]'::jsonb, 'mainnet',
                '2025-09-01', '2026-09-01', 'completed', '{"daily_limit_days": [], "period": {"days": 365}}'::jsonb)
        RETURNING id
    """))).scalar()
    await db_session.execute(text("""
        INSERT INTO backtest_trades (run_id, trade_no, symbol, side, entry_time, entry_price, qty, leverage, margin,
                                     entry_fee, exit_fee, funding, gross_pnl, net_pnl, return_pct, adverse_pct, exit_reason)
        VALUES (:id, 1, 'AUSDT', 1, '2025-09-02', 100, 1, 20, 5, 0.02, 0.02, 0, 0.54, 0.5, 10, -0.1, 'take_profit')
    """), {"id": run_id})
    await db_session.commit()
    transport = httpx.ASGITransport(app=app, client=("127.0.0.1", 50000))
    try:
        async with httpx.AsyncClient(transport=transport, base_url="http://test", headers={"X-API-Key": "test-key"}) as client:
            body = (await client.get("/api/live-test")).json()
            assert body["started_at"] is None and body["test"] is None and "per_trade_pct" in body["before"]
            missing = await client.post("/api/live-test/start", json={"backtest_run_id": 999999})
            assert missing.status_code == 422
            denied = await client.post("/api/live-test/start", json={"backtest_run_id": run_id}, headers={"X-API-Key": "no"})
            assert denied.status_code == 401
            body = (await client.post("/api/live-test/start", json={"backtest_run_id": run_id})).json()
            assert body["started_at"] is not None and body["test"]["trades"] == 0
            assert body["backtest"]["id"] == run_id and body["backtest"]["per_trade_pct"] == pytest.approx(0.5)
            assert body["verdict"] == "too_early" and body["settings_changed"] is False
            assert body["settings_at_start"] == body["settings_now"]
    finally:
        await db_session.execute(text("DELETE FROM backtest_runs WHERE id = :id"), {"id": run_id})
        await db_session.execute(text("DELETE FROM system_settings WHERE key IN :keys").bindparams(
            __import__("sqlalchemy").bindparam("keys", expanding=True)), {"keys": list(_KEYS)})
        await db_session.commit()
