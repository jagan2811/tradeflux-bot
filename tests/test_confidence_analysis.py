"""
Confidence vs Outcome (analytics/confidence_analysis.py): the statistics on
their own, then the whole query against the test DB with a dedicated
symbol -- an open trade is never a win, a rejected entry is never a trade,
and the totals reconcile with the position ledger.
"""
from datetime import datetime, timedelta

import numpy as np
import pytest
from sqlalchemy import text

from analytics import confidence_analysis as ca
from analytics.signal_analytics import SignalFilters
from core.models.enums import PositionSide, PositionStatus
from core.time_utils import utcnow
from database.models.position import Position

T0 = datetime(2026, 10, 1, 12, 0)


def _row(conf, status="CLOSED", pnl=1.0, fee=0.0, minutes=10, mark=None, leg="TP", opened=T0, entry=100.0, size=1.0):
    return {"signal_id": 1, "symbol": "X", "strategy_id": "S", "confidence": conf, "side": "LONG", "size": size,
            "entry": entry, "status": status, "realized_pnl": pnl, "commission_paid": fee, "opened_at": opened,
            "closed_at": opened + timedelta(minutes=minutes) if status == "CLOSED" else None, "mark": mark,
            "exit_leg": leg if status == "CLOSED" else None, "exit_client_order_id": None}


# --- statistics ---------------------------------------------------------
def test_wilson_range_is_honest_at_small_samples_and_100_percent():
    assert ca.wilson(0, 0) is None
    lo, hi = ca.wilson(5, 5)
    assert hi == 100.0 and lo == pytest.approx(56.55, abs=0.01)   # 5/5 is not "certainly 100%"
    lo, hi = ca.wilson(50, 100)
    assert lo == pytest.approx(40.38, abs=0.01) and hi == pytest.approx(59.62, abs=0.01)


def test_ranks_share_ties_and_spearman_matches_hand_value():
    assert list(ca._ranks(np.array([3.0, 1.0, 3.0, 2.0]))) == [2.5, 0.0, 2.5, 1.0]
    assert ca.spearman([1, 2, 3, 4], [1, 3, 2, 4]) == pytest.approx(0.8)
    assert ca.spearman([1, 2], [1, 2]) is None            # too few to say anything
    assert ca.spearman([1, 2, 3], [5, 5, 5]) is None      # no variation


def test_kaplan_meier_counts_open_trades_as_not_yet():
    # Closed at 10 and 30; two still open at 20 and 40 minutes old.
    curve = ca.kaplan_meier([10, 20, 30, 40], [True, False, True, False])
    assert curve == [[0.0, 1.0], [10, 0.75], [30, pytest.approx(0.375)]]
    assert ca.km_median(curve) == 30
    assert ca.km_at(curve, 15) == 0.75
    # One of three closed: half haven't closed yet, though the closed one
    # alone would give a "median" of 10 minutes.
    assert ca.km_median(ca.kaplan_meier([10, 20, 20], [True, False, False])) is None


def test_max_drawdown_follows_close_order():
    assert ca.max_drawdown([5, -3, -4, 10, -2]) == 7
    assert ca.max_drawdown([1, 2, 3]) == 0


def test_exit_kind_reads_leg_or_the_order_id():
    assert ca.exit_kind("TP", None) == "TP"
    assert ca.exit_kind(None, "NXS_EXIT_12_SL_R2") == "SL"
    assert ca.exit_kind("MANUAL", None) == "Manual"
    assert ca.exit_kind("TIMEOUT", None) == "Other"
    assert ca.exit_kind(None, None) == "Other"


def test_bands_include_the_top_edge_and_agree_with_sql_at_boundaries():
    edges = [50, 60, 80, 100]
    assert ca.band_labels(edges) == ["50–59", "60–79", "80–100"]
    assert ca._band_index(49.9, edges) == -1
    assert ca._band_index(round(0.6 * 100, 6), edges) == 1    # 0.6*100 is 60.00000000000001 unrounded
    assert ca._band_index(round(0.57 * 100, 6), edges) == 0   # 56.99999999999999 unrounded
    assert ca._band_index(100.0, edges) == 2


def test_parse_levels_falls_back_on_bad_input():
    assert ca.parse_levels("80, 60,60,150", [1]) == [60.0, 80.0]
    assert ca.parse_levels("abc", [1, 2]) == [1, 2]
    assert ca.parse_levels(None, [5]) == [5]


# --- trade stats --------------------------------------------------------
def test_open_trades_are_never_wins_or_losses():
    trades = ca.prepare([_row(90, pnl=2.0), _row(90, status="OPEN", pnl=0.0, mark=95.0)], T0 + timedelta(hours=1))
    s = ca.trade_stats(trades, min_n=1)
    assert (s["closed"], s["open"], s["wins"], s["losses"], s["win_rate"]) == (1, 1, 1, 0, 100.0)
    assert s["open_net"] == pytest.approx(-5.0) and s["net_now"] == pytest.approx(-3.0)
    assert s["profit_factor"] is None and s["no_losses_yet"]


def test_fees_turn_a_tiny_take_profit_into_a_loss():
    [t] = ca.prepare([_row(90, pnl=0.03, fee=0.05)], T0)
    assert t["outcome"] == "loss" and t["result"] == pytest.approx(-0.02)


def test_band_stats_times_and_profit_factor():
    rows = [_row(82, pnl=3.0, minutes=10), _row(83, pnl=1.0, minutes=30),
            _row(84, pnl=-2.0, minutes=50, leg="SL"), _row(91, pnl=4.0, minutes=5)]
    trades = ca.prepare(rows, T0 + timedelta(days=1))
    result = ca.analyse(trades, {}, {80: 4, 90: 1}, 10, [80, 90, 100], [80, 90], min_n=3)
    low, high = result["bands"]
    assert (low["label"], low["closed"], low["wins"], low["losses"]) == ("80–89", 3, 2, 1)
    assert low["avg_tp_minutes"] == pytest.approx(20) and low["avg_sl_minutes"] == pytest.approx(50)
    assert low["profit_factor"] == pytest.approx(2.0) and low["enough_data"]
    assert high["closed"] == 1 and not high["enough_data"]
    t80, t90 = result["thresholds"]
    assert t80["executed"] == 4 and t80["closed_net"] == pytest.approx(6.0)
    assert t90["executed"] == 1 and t90["filtered_out_pct"] == pytest.approx(90.0)


def test_relationship_needs_several_days_before_it_gives_a_verdict():
    rows = [_row(50 + i, pnl=float(i), opened=T0) for i in range(40)]
    rel = ca.analyse(ca.prepare(rows, T0 + timedelta(days=1)), {}, {}, 40, [50, 100], [], min_n=30)["relationship"]
    assert rel["rho"] == pytest.approx(1.0) and rel["verdict"]["key"] == "not_enough"

    rows = [_row(50 + i, pnl=float(i), opened=T0 + timedelta(days=i % 5)) for i in range(40)]
    rel = ca.analyse(ca.prepare(rows, T0 + timedelta(days=6)), {}, {}, 40, [50, 100], [], min_n=30)["relationship"]
    assert rel["ci"][0] > 0 and rel["verdict"]["key"] == "positive"


# --- the whole query, against the DB -------------------------------------
SYM = "ZZCONFTESTUSDT"


@pytest.fixture
async def seeded(db_session):
    async def clean():
        await db_session.execute(text("DELETE FROM signals WHERE symbol = :s"), {"s": SYM})
        await db_session.execute(text("DELETE FROM order_executions WHERE symbol = :s"), {"s": SYM})
        await db_session.execute(text("DELETE FROM positions WHERE symbol = :s"), {"s": SYM})
        await db_session.execute(text("DELETE FROM live_prices WHERE symbol = :s"), {"s": SYM})
        await db_session.commit()

    await clean()
    now = utcnow()

    async def position(status, pnl, fee, opened_min_ago, closed_min_ago=None):
        p = Position(bot_id=998, strategy_id="CONF_TEST", symbol=SYM, side=PositionSide.LONG, size=1.0,
                     avg_entry_price=100.0, realized_pnl=pnl, commission_paid=fee, status=status,
                     opened_at=now - timedelta(minutes=opened_min_ago),
                     closed_at=now - timedelta(minutes=closed_min_ago) if closed_min_ago is not None else None)
        db_session.add(p)
        await db_session.flush()
        return p.id

    async def order(cid, status, filled, position_id, leg):
        await db_session.execute(text("""
            INSERT INTO order_executions (client_order_id, bot_id, strategy_id, symbol, side, order_type, status,
                                          price, quantity, filled_quantity, position_id, leg, created_at, updated_at)
            VALUES (:cid, 998, 'CONF_TEST', :sym, 'BUY', 'MARKET', CAST(:status AS orderstatus), 100, 1, :filled,
                    :pid, :leg, :now, :now)
        """), {"cid": cid, "sym": SYM, "status": status, "filled": filled, "pid": position_id, "leg": leg, "now": now})

    win = await position(PositionStatus.CLOSED, 1.0, 0.1, 60, 40)     # TP after 20 min: +0.9 net
    loss = await position(PositionStatus.CLOSED, -2.0, 0.1, 50, 20)   # closed by hand: -2.1 net
    still_open = await position(PositionStatus.OPEN, 0.0, 0.1, 30)    # mark 97: -3.1 now
    await order("NXS_CONFTEST_E1", "FILLED", 1, win, "ENTRY")
    await order(f"NXS_EXIT_{win}_TP", "FILLED", 1, win, "TP")
    await order("NXS_CONFTEST_E2", "FILLED", 1, loss, "ENTRY")
    await order(f"NXS_EXIT_{loss}_MANUAL", "FILLED", 1, loss, "MANUAL")
    await order(f"NXS_EXIT_{loss}_TP", "CANCELED", 0, loss, "TP")     # unfilled: not the exit
    await order("NXS_CONFTEST_E3", "FILLED", 1, still_open, "ENTRY")
    await order("NXS_CONFTEST_E4", "REJECTED", 0, None, "ENTRY")
    await db_session.execute(text("INSERT INTO live_prices (symbol, price, updated_at) VALUES (:s, 97.0, :now)"),
                             {"s": SYM, "now": now})
    signals = [(0.92, "submitted", "NXS_CONFTEST_E1"), (0.81, "submitted", "NXS_CONFTEST_E2"),
               (0.86, "submitted", "NXS_CONFTEST_E3"), (0.95, "submitted", "NXS_CONFTEST_E4"),
               (0.83, "blocked", None), (0.55, "skipped", None), (0.80, "submitted", "NXS_CONFTEST_GONE")]
    for i, (conf, decision, cid) in enumerate(signals):
        await db_session.execute(text("""
            INSERT INTO signals (created_at, bot_id, strategy_id, symbol, side, confidence, entry_price, decision,
                                 client_order_id)
            VALUES (:t, 998, 'CONF_TEST', :sym, 'BUY', :conf, 100, :decision, :cid)
        """), {"t": now - timedelta(minutes=61 + i), "sym": SYM, "conf": conf, "decision": decision, "cid": cid})
    await db_session.commit()
    yield db_session
    await clean()


async def test_query_counts_only_filled_entries_and_reconciles_with_the_ledger(seeded):
    now = utcnow()
    f = SignalFilters(since=now - timedelta(hours=3), until=now + timedelta(minutes=1), symbol=SYM)
    data = await ca.load(seeded, f, [50, 80, 85, 90, 100], [80, 90], 1, now)
    s = data["summary"]
    assert (s["signals"], s["executed"], s["closed"], s["open"], s["wins"], s["losses"]) == (7, 3, 2, 1, 1, 1)
    assert s["win_rate"] == 50.0
    ledger = (await seeded.execute(text(
        "SELECT SUM(realized_pnl - commission_paid) FROM positions WHERE symbol = :s AND status = 'CLOSED'"
    ), {"s": SYM})).scalar()
    assert s["closed_net"] == pytest.approx(ledger) == pytest.approx(-1.2)
    assert s["open_net"] == pytest.approx(-3.1) and s["net_now"] == pytest.approx(-4.3)

    bands = {b["label"]: b for b in data["bands"]}
    assert bands["50–79"]["signals"] == 1 and bands["50–79"]["executed"] == 0
    assert bands["80–84"]["signals"] == 3 and bands["80–84"]["exits"]["Manual"] == 1   # 0.80 belongs to 80–84
    assert bands["85–89"]["open"] == 1 and bands["85–89"]["win_rate"] is None
    assert bands["90–100"]["exits"]["TP"] == 1 and bands["90–100"]["signals"] == 2      # rejected 0.95 is a signal, not a trade
    assert bands["90–100"]["avg_tp_minutes"] == pytest.approx(20, abs=0.1)

    t80, t90 = data["thresholds"]
    assert (t80["signals"], t80["executed"]) == (6, 3)
    assert (t90["signals"], t90["executed"]) == (2, 1)
    assert data["context"]["lost_orders"] == 1
    assert any("aren't counted as wins" in n["text"] for n in data["notes"])
