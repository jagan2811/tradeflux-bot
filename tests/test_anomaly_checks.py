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
                market_data_age_s=2, running_bots=5, entries_last_hours=3,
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
    assert ac.check_trading_stalled(healthy(entries_last_hours=0, running_bots=0)) == []     # all paused or stopped


def test_exchange_checks_are_skipped_without_a_broker_and_failures_are_isolated(monkeypatch):
    ctx = healthy(broker_ok=False, broker_error="timeout", positions=[position()])
    findings, ran, failed, skipped = run_checks(ctx)
    assert "ledger_broker_mismatch" in skipped and "broker_unreachable" in keys(findings)

    def boom(_ctx):
        raise RuntimeError("bad data")
    monkeypatch.setattr(ac, "CHECKS", [("x", "system", False, boom)] + ac.CHECKS[4:5])
    findings, ran, failed, skipped = run_checks(healthy())
    assert failed == ["x"] and ran == ["broker_unreachable"]


# --- engine roster (bots the trading engine actually has loaded) -------------
ENGINE = "engine-1"


def bot(bid, symbol="BTCUSDT", status="Running", age_min=60):
    return {"id": bid, "symbol": symbol, "status": status, "created_at": NOW - timedelta(minutes=age_min)}


def loaded(bid, symbol="BTCUSDT", warmed=True, instance=ENGINE, reported_s=10, loaded_min=30):
    return {"bot_id": bid, "symbol": symbol, "instance_id": instance, "warmed": warmed,
            "reported_at": NOW - timedelta(seconds=reported_s), "loaded_at": NOW - timedelta(minutes=loaded_min)}


def roster_ctx(bots, roster, uptime_s=3600, **kw):
    return healthy(bots=bots, engine_roster=roster, engine_instance=ENGINE, engine_uptime_s=uptime_s, **kw)


def test_roster_in_sync_is_clean():
    ctx = roster_ctx([bot(1), bot(2, "ETHUSDT")], [loaded(1), loaded(2, "ETHUSDT")])
    assert run_checks(ctx)[0] == []


def test_recreated_bots_the_engine_never_loaded_are_critical():
    """The live incident: roster recreated, engine still on the deleted bots."""
    ctx = roster_ctx([bot(568), bot(569, "ETHUSDT")], [loaded(464), loaded(465, "ETHUSDT")])
    found = {f.check_key: f for f in run_checks(ctx)[0]}
    assert set(found) == {"bot_not_loaded", "deleted_bot_loaded"}
    assert found["bot_not_loaded"].severity == "critical"
    assert found["bot_not_loaded"].data == {"bot_ids": [568, 569], "running": 2}
    assert found["deleted_bot_loaded"].data == {"bot_ids": [464, 465]}


def test_paused_unloaded_bot_is_only_a_warning():
    ctx = roster_ctx([bot(1), bot(2, status="Paused")], [loaded(1)])
    [f] = ac.check_bot_not_loaded(ctx)
    assert f.severity == "warning"


def test_brand_new_bot_gets_a_grace_period():
    ctx = roster_ctx([bot(1), bot(2, age_min=1)], [loaded(1)])
    assert ac.check_bot_not_loaded(ctx) == []


def test_roster_from_a_previous_engine_run_counts_as_unreported():
    ctx = roster_ctx([bot(1)], [loaded(1, instance="old-engine")])
    assert keys(run_checks(ctx)[0]) == ["engine_roster_unreported"]


def test_an_engine_with_no_bots_loaded_is_critical_while_bots_run():
    """The live incident: every bot on a strategy the engine didn't know,
    skipped every 30 s while Bot Center showed them Running."""
    [f] = ac.check_engine_roster_unreported(roster_ctx([bot(1), bot(2, "ETHUSDT")], []))
    assert f.severity == "critical"
    assert f.title == "Trading engine has none of the bots loaded"
    assert f.data == {"bots": 2, "running": 2}


def test_no_bots_loaded_is_a_warning_when_none_should_run():
    [f] = ac.check_engine_roster_unreported(roster_ctx([bot(1, status="Stopped")], []))
    assert f.severity == "warning"


def test_unreported_roster_waits_for_startup():
    assert ac.check_engine_roster_unreported(roster_ctx([bot(1)], [], uptime_s=30)) == []


def test_stale_roster_means_the_reload_loop_stopped():
    [f] = ac.check_engine_roster_unreported(roster_ctx([bot(1)], [loaded(1, reported_s=600)]))
    assert f.title == "Trading engine stopped refreshing its bot list"


def test_unwarmed_bot_is_flagged_only_during_its_live_warmup_window():
    assert keys(ac.check_bot_cold_start(roster_ctx([bot(1)], [loaded(1, warmed=False, loaded_min=5)]))) == ["bot_cold_start"]
    assert ac.check_bot_cold_start(roster_ctx([bot(1)], [loaded(1, warmed=False, loaded_min=90)])) == []


def test_roster_checks_stay_quiet_while_the_engine_is_down():
    ctx = roster_ctx([bot(1)], [], heartbeats={"trading_engine": 600, "monitor_loop": 4})
    assert keys(run_checks(ctx)[0]) == ["engine_down"]


# --- A trade opening or closing while the scan reads ------------------------------------------
# 3 Oct 2026: two positions opened between the scan's ledger read and its
# Binance read were flagged "on Binance, not in the ledger" (and their
# take-profits "not tracked"). The ledger is re-read after Binance; a sync
# finding needs both reads to disagree.

def test_a_position_opened_mid_scan_is_not_flagged():
    ctx = healthy(positions=[], open_orders=[],
                  broker_positions={"ETHUSDT": 0.041},
                  broker_orders=[{"client_order_id": "NXS_EXIT_8634_TP", "symbol": "ETHUSDT"}],
                  position_status_by_id={8634: "OPEN"},
                  ledger_after={"position_qty": {"ETHUSDT": 0.041}, "open_order_ids": {"NXS_EXIT_8634_TP"}})
    assert ac.check_untracked_broker_position(ctx) == []
    assert ac.check_untracked_broker_orders(ctx) == []


def test_a_position_closed_mid_scan_is_not_flagged():
    ctx = healthy(positions=[position()], broker_positions={},
                  ledger_after={"position_qty": {}, "open_order_ids": set()})
    assert ac.check_ledger_broker_mismatch(ctx) == []


def test_a_brand_new_position_gets_a_grace_period():
    """The live case: QUSDT 5 s old, ledger 1436 while Binance already had 1918."""
    young = position(size=1436.0, age_min=5 / 60)
    assert ac.check_ledger_broker_mismatch(healthy(positions=[young], broker_positions={"KASUSDT": 1918.0})) == []
    old = position(size=1436.0, age_min=2)
    assert keys(ac.check_ledger_broker_mismatch(healthy(positions=[old], broker_positions={"KASUSDT": 1918.0})))         == ["ledger_broker_mismatch"]


def test_a_position_whose_entry_is_still_filling_is_not_compared():
    pos = position(size=1436.0, age_min=10)
    filling = order("NXS_ENT_1", status="PARTIALLY_FILLED", leg="ENTRY", order_type="LIMIT")
    assert ac.check_ledger_broker_mismatch(
        healthy(positions=[pos], broker_positions={"KASUSDT": 1918.0}, open_orders=[filling])) == []
    # Only an entry order counts: a resting take-profit doesn't explain a size gap.
    assert keys(ac.check_ledger_broker_mismatch(
        healthy(positions=[pos], broker_positions={"KASUSDT": 1918.0}, open_orders=[order("NXS_EXIT_1_TP")])))         == ["ledger_broker_mismatch"]


def test_a_first_entry_fill_before_the_ledger_opens_the_position_is_not_flagged():
    filling = order("NXS_ENT_1", status="NEW", leg="ENTRY", order_type="LIMIT", pid=None)
    ctx = healthy(broker_positions={"KASUSDT": 50.0}, open_orders=[filling],
                  ledger_after={"position_qty": {}, "open_order_ids": {"NXS_ENT_1"}})
    assert ac.check_untracked_broker_position(ctx) == []


def test_a_real_mismatch_is_still_reported_when_both_reads_agree():
    still_missing = {"position_qty": {}, "open_order_ids": set()}
    assert keys(ac.check_untracked_broker_position(healthy(broker_positions={"SOLUSDT": -3.0}, ledger_after=still_missing))) \
        == ["untracked_broker_position"]
    still_open = {"position_qty": {"KASUSDT": 100.0}, "open_order_ids": set()}
    assert keys(ac.check_ledger_broker_mismatch(healthy(positions=[position()], broker_positions={}, ledger_after=still_open))) \
        == ["ledger_broker_mismatch"]
