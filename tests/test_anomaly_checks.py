from datetime import datetime, timedelta

from monitoring import anomaly_checks as ac
from monitoring.anomaly_checks import ScanContext, run_checks

NOW = datetime(2026, 9, 26, 16, 0)


def position(pid=1, symbol="KASUSDT", side="LONG", size=100.0, entry=1.0, age_min=60, sl=True, mark=1.1, candle_age=30):
    return {"id": pid, "bot_id": 7, "symbol": symbol, "side": side, "size": size, "entry": entry,
            "opened_at": NOW - timedelta(minutes=age_min), "stop_loss_enabled": sl, "mark": mark,
            "candle_age_s": candle_age, "leverage": 10.0}


def order(cid, status="NEW", leg="TP", pid=1, order_type="TAKE_PROFIT_MARKET", age_s=60, review=None):
    return {"client_order_id": cid, "symbol": "KASUSDT", "position_id": pid, "status": status, "leg": leg,
            "order_type": order_type, "created_at": NOW - timedelta(seconds=age_s), "review_reason": review}


def healthy(**overrides):
    base = dict(now=NOW, broker_ok=True, heartbeats={"trading_engine": 3, "monitor_loop": 4},
                market_data_age_s=2, bot_count=5, entries_last_hours=3,
                limits={"max_concurrent_positions": 50, "max_aggregate_notional_pct": 0.5, "max_daily_drawdown_pct": 0.3},
                equity=10_000, baseline=10_000)
    base.update(overrides)
    return ScanContext(**base)


def keys(findings):
    return sorted(f.check_key for f in findings)


def test_a_healthy_system_has_no_findings():
    ctx = healthy(positions=[position(sl=False)], open_orders=[order("NXS_EXIT_1_TP")],
                  broker_positions={"KASUSDT": 100.0}, broker_orders=[{"client_order_id": "NXS_EXIT_1_TP", "symbol": "KASUSDT"}],
                  position_status_by_id={1: "OPEN"})
    findings, ran, failed, skipped = run_checks(ctx)
    assert findings == [] and failed == [] and skipped == []
    assert len(ran) == len(ac.CHECKS)


def test_position_flat_on_exchange_is_a_critical_mismatch():
    [f] = ac.check_ledger_broker_mismatch(healthy(positions=[position()], broker_positions={}))
    assert f.severity == "critical" and f.fingerprint == "ledger_broker_mismatch:1"
    assert "closed on exchange" in f.title


def test_exchange_position_without_a_ledger_position():
    [f] = ac.check_untracked_broker_position(healthy(broker_positions={"SOLUSDT": -3.0}))
    assert f.component.endswith("SOLUSDT") and f.data["broker_qty"] == -3.0


def test_exit_order_left_on_exchange_for_a_closed_position_is_an_orphan():
    ctx = healthy(broker_orders=[{"client_order_id": "NXS_EXIT_9_TP_R3", "symbol": "KASUSDT", "type": "TAKE_PROFIT_MARKET"}],
                  position_status_by_id={9: "CLOSED"})
    assert keys(ac.check_orphan_broker_orders(ctx)) == ["orphan_broker_order"]
    assert ac.check_untracked_broker_orders(ctx) == []   # not double-reported


def test_live_exchange_order_the_ledger_expired_is_untracked():
    ctx = healthy(broker_orders=[{"client_order_id": "NXS_EXIT_1_TP", "symbol": "KASUSDT"}], position_status_by_id={1: "OPEN"})
    assert keys(ac.check_untracked_broker_orders(ctx)) == ["untracked_broker_order"]


def test_naked_position_respects_grace_and_stop_loss_setting():
    tp_only = [order("NXS_EXIT_1_TP")]
    assert ac.check_naked_positions(healthy(positions=[position(sl=False)], open_orders=tp_only)) == []
    [f] = ac.check_naked_positions(healthy(positions=[position(sl=True)], open_orders=tp_only))
    assert f.data["missing"] == ["SL"]
    assert ac.check_naked_positions(healthy(positions=[position(age_min=1)], open_orders=[])) == []


def test_retry_storm_escalates_with_count():
    ctx = healthy(positions=[position()], exit_orders_last_hour={1: 12})
    assert ac.check_bracket_retry_storm(ctx)[0].severity == "warning"
    ctx.exit_orders_last_hour = {1: 282}
    assert ac.check_bracket_retry_storm(ctx)[0].severity == "critical"


def test_stuck_orders():
    ctx = healthy(open_orders=[
        order("A", status="PENDING_NEW", age_s=400),
        order("B", status="NEW", order_type="MARKET", leg="ENTRY", pid=None, age_s=200),
        order("C", status="NEW", age_s=99999),       # a resting TP is supposed to wait
    ])
    assert sorted(f.fingerprint for f in ac.check_stuck_orders(ctx)) == ["stuck_order:A", "stuck_order:B"]


def test_slippage_is_measured_against_the_side():
    fills = [{"id": 1, "symbol": "X", "side": "BUY", "expected": 100.0, "fill_price": 101.5},
             {"id": 2, "symbol": "Y", "side": "SELL", "expected": 100.0, "fill_price": 100.1}]
    [f] = ac.check_high_slippage(healthy(fills_24h=fills))   # average 0.70%
    assert round(f.data["worst_pct"], 6) == 1.5 and f.data["worst_order_id"] == 1


def test_one_outlier_fill_is_not_a_slippage_pattern():
    ok = [{"id": i, "symbol": "X", "side": "BUY", "expected": 100.0, "fill_price": 100.1} for i in range(50)]
    outlier = [{"id": 99, "symbol": "Q", "side": "SELL", "expected": 106.0, "fill_price": 104.5}]
    assert ac.check_high_slippage(healthy(fills_24h=ok + outlier)) == []
    three = [{**outlier[0], "id": 99 + i} for i in range(3)]
    assert ac.check_high_slippage(healthy(fills_24h=ok + three))[0].data["bad_fills"] == 3


def test_long_only_book_is_expected_when_shorts_are_disabled():
    book = [position(pid=i, symbol=f"S{i}USDT") for i in range(12)]
    assert ac.check_directional_concentration(healthy(positions=book)) != []
    assert ac.check_directional_concentration(healthy(positions=book, shorts_allowed=False)) == []


def test_risk_limits():
    ctx = healthy(margin_used=460.0, equity=1000.0, baseline=1000.0)
    assert ac.check_margin_near_limit(ctx)[0].severity == "warning"
    ctx.margin_used = 600.0
    assert ac.check_margin_near_limit(ctx)[0].severity == "critical"
    ctx.equity = 760.0                          # 24% down, limit 30%
    assert ac.check_drawdown_near_limit(ctx)[0].severity == "warning"
    ctx.equity = 720.0                          # 28% down
    assert ac.check_drawdown_near_limit(ctx)[0].severity == "critical"


def test_failed_order_spike_only_while_still_happening():
    burst = {"REJECTED": 4, "EXPIRED": 66}
    assert ac.check_failed_order_spike(healthy(failed_orders_last_hour=burst, last_failed_order_at=NOW - timedelta(minutes=2))) != []
    assert ac.check_failed_order_spike(healthy(failed_orders_last_hour=burst, last_failed_order_at=NOW - timedelta(minutes=28))) == []
    assert ac.check_failed_order_spike(healthy(failed_orders_last_hour={"EXPIRED": 3}, last_failed_order_at=NOW)) == []


def test_system_heartbeats_and_market_data():
    ctx = healthy(heartbeats={"trading_engine": 3}, market_data_age_s=500)
    assert [f.fingerprint for f in ac.check_engine_heartbeats(ctx)] == ["engine_down:monitor_loop"]
    assert ac.check_market_data(ctx)[0].severity == "critical"


def test_stall_is_not_reported_while_the_engine_is_down():
    assert ac.check_trading_stalled(healthy(entries_last_hours=0)) != []
    assert ac.check_trading_stalled(healthy(entries_last_hours=0, heartbeats={})) == []


def test_exchange_checks_are_skipped_without_a_broker_and_failures_are_isolated(monkeypatch):
    ctx = healthy(broker_ok=False, broker_error="timeout", positions=[position()])
    findings, ran, failed, skipped = run_checks(ctx)
    assert "ledger_broker_mismatch" in skipped and "broker_unreachable" in keys(findings)

    def boom(_ctx):
        raise RuntimeError("bad data")
    monkeypatch.setattr(ac, "CHECKS", [("x", "system", False, boom)] + ac.CHECKS[4:5])
    findings, ran, failed, skipped = run_checks(healthy())
    assert failed == ["x"] and ran == ["broker_unreachable"]
