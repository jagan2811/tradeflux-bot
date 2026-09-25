from datetime import datetime, timedelta

import pytest

from analytics.trade_analytics import compute_trade_analytics, trade_return_pct

T0 = datetime(2026, 9, 21, 14, 0, 0)  # a Monday, 14:00 UTC


def trade(symbol, net_pnl, hold_minutes, size=100.0, entry=1.0, leverage=10.0, opened=T0):
    return {
        "symbol": symbol, "net_pnl": net_pnl, "size": size, "entry": entry, "leverage": leverage,
        "opened_at": opened, "closed_at": opened + timedelta(minutes=hold_minutes),
    }


def test_return_is_measured_on_margin_not_notional():
    # $100 notional at 10x ties up $10 of margin -- a $2 profit is +20%.
    assert trade_return_pct(2.0, 100.0, 1.0, 10.0) == pytest.approx(20.0)


def test_empty_input_produces_no_numbers_rather_than_crashing():
    result = compute_trade_analytics([], [])
    assert result["summary"]["closed_trades"] == 0
    assert result["summary"]["win_rate"] is None
    assert result["summary"]["profit_factor"] is None
    assert result["activity"]["busiest_hour"] is None
    assert result["pair_performance"]["pairs"] == []


def test_summary_win_rate_profit_factor_and_expectancy():
    trades = [trade("BTCUSDT", 3.0, 30), trade("BTCUSDT", 1.0, 60), trade("ETHUSDT", -2.0, 10)]
    s = compute_trade_analytics(trades, [])["summary"]
    assert s["wins"] == 2 and s["losses"] == 1
    assert s["win_rate"] == pytest.approx(200 / 3)
    assert s["profit_factor"] == pytest.approx(2.0)  # 4 gross profit / 2 gross loss
    assert s["expectancy"] == pytest.approx(2 / 3)
    assert s["avg_hold_winners_seconds"] == pytest.approx(45 * 60)
    assert s["avg_hold_losers_seconds"] == pytest.approx(10 * 60)


def test_profit_factor_is_none_with_no_losses():
    s = compute_trade_analytics([trade("BTCUSDT", 1.0, 5)], [])["summary"]
    assert s["profit_factor"] is None


def test_a_breakeven_trade_counts_as_a_loss_not_a_win():
    s = compute_trade_analytics([trade("BTCUSDT", 0.0, 5)], [])["summary"]
    assert s["wins"] == 0 and s["losses"] == 1


def test_every_trade_lands_in_exactly_one_return_bucket():
    # -50%, -20%, -5%, +5%, +20%, +45%, +75%, +150% on $10 margin
    pnls = [-5.0, -2.0, -0.5, 0.5, 2.0, 4.5, 7.5, 15.0]
    buckets = compute_trade_analytics([trade("X", p, 5) for p in pnls], [])["distribution"]["buckets"]
    assert [b["count"] for b in buckets] == [1] * 8
    assert [b["positive"] for b in buckets] == [False, False, False, True, True, True, True, True]


def test_heatmap_counts_fills_by_weekday_and_hour():
    fills = [T0, T0 + timedelta(minutes=5), T0 + timedelta(days=5, hours=-12)]  # Mon 14:00 x2, Sat 02:00
    a = compute_trade_analytics([], fills)["activity"]
    assert a["grid"][0][14] == 2
    assert a["grid"][5][2] == 1
    assert a["busiest_hour"] == 14
    assert a["busiest_day"] == "Mon"
    assert a["weekend_share_pct"] == pytest.approx(100 / 3)
    assert a["overnight_share_pct"] == pytest.approx(100 / 3)


def test_pairs_sorted_by_total_pnl_with_best_and_worst_by_avg_return():
    trades = [trade("BTCUSDT", 1.0, 5), trade("SOLUSDT", 3.0, 5), trade("DOGEUSDT", -1.0, 5)]
    p = compute_trade_analytics(trades, [])["pair_performance"]
    assert [x["symbol"] for x in p["pairs"]] == ["SOLUSDT", "BTCUSDT", "DOGEUSDT"]
    assert p["best"]["symbol"] == "SOLUSDT"
    assert p["worst"]["symbol"] == "DOGEUSDT"
    assert p["profitable_pairs"] == 2


def test_single_pair_has_no_separate_worst_pair():
    p = compute_trade_analytics([trade("BTCUSDT", 1.0, 5)], [])["pair_performance"]
    assert p["best"]["symbol"] == "BTCUSDT"
    assert p["worst"] is None


def test_longer_holds_with_better_returns_correlate_positively():
    trades = [trade("X", 0.5, 10), trade("X", 1.0, 120), trade("X", 2.0, 600)]
    h = compute_trade_analytics(trades, [])["hold_vs_return"]
    assert h["correlation"] > 0.9
    assert h["best_band"]["label"] == "4–24h"
    assert h["worst_band"]["label"] == "under 15m"
