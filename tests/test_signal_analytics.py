"""
Signal Analytics status rules and aggregation, against the shared DB
with a dedicated test symbol (cleaned up afterwards). Status is derived
from the linked order at query time -- see analytics/signal_analytics.py.
"""
from datetime import timedelta

import pytest
from sqlalchemy import text

from analytics import signal_analytics
from analytics.signal_analytics import SignalFilters
from core.time_utils import utcnow

SYM = "ZZSIGTESTUSDT"


@pytest.fixture
async def seeded(db_session):
    async def clean():
        await db_session.execute(text("DELETE FROM signals WHERE symbol = :s"), {"s": SYM})
        await db_session.execute(text("DELETE FROM order_executions WHERE client_order_id LIKE 'NXS_SIGTEST_%'"))
        await db_session.commit()

    await clean()
    now = utcnow()
    orders = [("NXS_SIGTEST_FILLED", "FILLED", 1.0), ("NXS_SIGTEST_PARTIAL", "CANCELED", 0.4),
              ("NXS_SIGTEST_REJECTED", "REJECTED", 0.0), ("NXS_SIGTEST_NEW", "NEW", 0.0)]
    for cid, status, filled in orders:
        await db_session.execute(text("""
            INSERT INTO order_executions (client_order_id, bot_id, strategy_id, symbol, side, order_type, status,
                                          price, quantity, filled_quantity, leg, created_at, updated_at)
            VALUES (:cid, 999, 'TEST', :sym, 'BUY', 'MARKET', CAST(:status AS orderstatus), 1, 1, :filled, 'ENTRY', :now, :now)
        """), {"cid": cid, "sym": SYM, "status": status, "filled": filled, "now": now})
    signals = [
        ("BUY", 0.95, "submitted", None, "NXS_SIGTEST_FILLED"),
        ("BUY", 0.90, "submitted", None, "NXS_SIGTEST_PARTIAL"),   # partial fill then cancelled -> executed
        ("BUY", 0.85, "submitted", None, "NXS_SIGTEST_REJECTED"),
        ("BUY", 0.82, "submitted", None, "NXS_SIGTEST_NEW"),
        ("BUY", 0.81, "blocked", "risk: margin", None),
        ("SELL", 0.72, "skipped", "short positions disabled", None),
        ("BUY", 0.45, "skipped", "confidence 45% < 80% threshold", None),
    ]
    for i, (side, conf, decision, reason, cid) in enumerate(signals):
        await db_session.execute(text("""
            INSERT INTO signals (created_at, bot_id, strategy_id, symbol, side, confidence, entry_price, decision,
                                 skip_reason, client_order_id)
            VALUES (:t, 999, 'TEST_STRAT', :sym, :side, :conf, 1.0, :decision, :reason, :cid)
        """), {"t": now - timedelta(minutes=i), "sym": SYM, "side": side, "conf": conf,
               "decision": decision, "reason": reason, "cid": cid})
    await db_session.commit()
    yield db_session
    await clean()


def window(**kw):
    now = utcnow()
    return SignalFilters(since=now - timedelta(hours=1), until=now + timedelta(minutes=1), symbol=SYM, **kw)


async def test_statuses_are_derived_from_the_linked_order(seeded):
    data = await signal_analytics.overview(seeded, window())
    k = data["kpis"]
    assert (k["total"], k["buy"], k["sell"]) == (7, 6, 1)
    assert (k["executed"], k["failed"], k["pending"], k["blocked"], k["skipped"]) == (2, 1, 1, 1, 2)
    assert k["conversion_pct"] == pytest.approx(2 / 7 * 100, abs=0.01)
    assert (k["min_confidence"], k["max_confidence"]) == (45.0, 95.0)
    [coin] = data["coins"]
    assert coin["symbol"] == SYM and coin["total"] == 7


async def test_filters_narrow_every_figure(seeded):
    only_skipped = await signal_analytics.overview(seeded, window(status="skipped"))
    assert only_skipped["kpis"]["total"] == 2
    high_conf_buys = await signal_analytics.overview(seeded, window(side="BUY", conf_min=0.8))
    assert high_conf_buys["kpis"]["total"] == 5
    dist = {d["label"]: d["count"] for d in (await signal_analytics.overview(seeded, window()))["distribution"]}
    assert dist["0–50%"] == 1 and dist["70–80%"] == 1 and dist["80–90%"] == 3 and dist["90–100%"] == 2  # 0.90 falls in 90–100%


async def test_coin_detail_history_links_trades_and_reasons(seeded):
    detail = await signal_analytics.coin_detail(seeded, window(), limit=3)
    assert detail["history_total"] == 7 and len(detail["history"]) == 3
    newest = detail["history"][0]
    assert newest["status"] == "executed" and newest["client_order_id"] == "NXS_SIGTEST_FILLED"
    older = await signal_analytics.coin_detail(seeded, window(), limit=10, offset=4)
    assert [h["reason"] for h in older["history"]] == ["risk: margin", "short positions disabled", "confidence 45% < 80% threshold"]
    assert sum(t["count"] for t in detail["trend"]) == 7 and detail["bucket"] == "hour"


async def test_coins_without_signals_are_listed_with_zeros(db_session):
    """Every coin a bot trades appears, even with nothing in the window."""
    bot_symbol = (await db_session.execute(text("SELECT symbol FROM bots ORDER BY id LIMIT 1"))).scalar()
    if bot_symbol is None:
        pytest.skip("no bots configured")
    long_ago = utcnow() - timedelta(days=3650)
    data = await signal_analytics.overview(db_session, SignalFilters(
        since=long_ago, until=long_ago + timedelta(minutes=1), symbol=bot_symbol))
    assert data["kpis"]["total"] == 0 and data["kpis"]["coins"] == 0
    [row] = data["coins"]
    assert row["symbol"] == bot_symbol and row["total"] == 0 and row["avg_confidence"] is None
    assert row["conversion_pct"] is None
    assert bot_symbol in data["options"]["symbols"]
