from datetime import datetime, timedelta

import pytest

from analytics.dashboard import summarize_holdings, summarize_monthly_pnl, summarize_pnl_composition
from analytics.portfolio_analytics import build_daily_series


def pos(symbol, size, entry, mark, side="LONG", leverage=10.0):
    return {"symbol": symbol, "side": side, "size": size, "entry": entry, "mark": mark, "leverage": leverage}


def test_holdings_group_by_symbol_and_allocate_by_notional():
    h = summarize_holdings([pos("BTCUSDT", 0.01, 60000, 61000), pos("BTCUSDT", 0.01, 62000, 61000), pos("SOLUSDT", 10, 100, 110)])
    btc, sol = h["rows"]
    assert btc["symbol"] == "BTCUSDT" and btc["positions"] == 2
    assert btc["value"] == pytest.approx(1220.0)
    assert btc["avg_entry"] == pytest.approx(61000.0)
    assert btc["unrealized"] == pytest.approx(0.0)  # +10 and -10
    assert sol["unrealized"] == pytest.approx(100.0)
    assert btc["allocation_pct"] + sol["allocation_pct"] == pytest.approx(100.0)
    assert h["total_margin"] == pytest.approx((1220 + 1100) / 10)


def test_short_position_profits_when_price_falls():
    h = summarize_holdings([pos("ETHUSDT", 1, 3000, 2900, side="SHORT")])
    assert h["rows"][0]["unrealized"] == pytest.approx(100.0)


def test_unknown_mark_falls_back_to_entry():
    h = summarize_holdings([pos("XUSDT", 5, 2.0, None)])
    assert h["rows"][0]["value"] == pytest.approx(10.0)
    assert h["rows"][0]["unrealized"] == 0.0


def test_no_open_positions():
    h = summarize_holdings([])
    assert h["rows"] == [] and h["total_value"] == 0.0


def test_monthly_pnl_zero_fills_the_window_and_finds_extremes():
    now = datetime(2026, 9, 26)
    closed = [
        {"symbol": "SOLUSDT", "net_pnl": 5.0, "closed_at": datetime(2026, 9, 3)},
        {"symbol": "XRPUSDC", "net_pnl": -2.0, "closed_at": datetime(2026, 9, 10)},
        {"symbol": "BTCUSDT", "net_pnl": 1.0, "closed_at": datetime(2026, 7, 1)},
        {"symbol": "OLDUSDT", "net_pnl": 99.0, "closed_at": datetime(2025, 1, 1)},  # outside window
    ]
    m = summarize_monthly_pnl(closed, now, months=4)
    assert [(s["year"], s["month"]) for s in m["months"]] == [(2026, 6), (2026, 7), (2026, 8), (2026, 9)]
    assert [s["pnl"] for s in m["months"]] == [0.0, 1.0, 0.0, 3.0]
    assert m["best_month"]["month"] == 9 and m["worst_month"]["month"] == 7
    assert m["best_trade"]["symbol"] == "OLDUSDT"  # extremes span all history, not just the window
    assert m["worst_trade"]["symbol"] == "XRPUSDC"
    assert m["win_rate"] == pytest.approx(75.0)


def test_monthly_window_wraps_across_a_year_boundary():
    m = summarize_monthly_pnl([], datetime(2026, 2, 15), months=3)
    assert [(s["year"], s["month"]) for s in m["months"]] == [(2025, 12), (2026, 1), (2026, 2)]
    assert m["win_rate"] is None and m["best_trade"] is None


def test_series_supports_hourly_steps():
    start = datetime(2026, 9, 26, 9, 30)
    end = datetime(2026, 9, 26, 12, 10)
    pts = build_daily_series(start, 100.0, end, 103.0, [(datetime(2026, 9, 26, 10, 15), 2.0)], step=timedelta(hours=1))
    assert [p[0] for p in pts] == [start, datetime(2026, 9, 26, 10), datetime(2026, 9, 26, 11), datetime(2026, 9, 26, 12), end]
    assert [p[1] for p in pts] == [100.0, 100.0, 102.0, 102.0, 103.0]


def test_pnl_composition_splits_realized_and_unrealized():
    closed = [{"net_pnl": 5.0}, {"net_pnl": -2.0}, {"net_pnl": 3.0}]
    positions = [
        {"side": "LONG", "size": 2.0, "entry": 10.0, "mark": 11.0},   # +2
        {"side": "SHORT", "size": 1.0, "entry": 10.0, "mark": 10.5},  # -0.5
        {"side": "LONG", "size": 1.0, "entry": 10.0, "mark": None},   # unknown -> skipped
    ]
    c = summarize_pnl_composition(closed, positions)
    assert c["realized_gains"] == pytest.approx(8.0)
    assert c["realized_losses"] == pytest.approx(-2.0)
    assert c["unrealized_gains"] == pytest.approx(2.0)
    assert c["unrealized_losses"] == pytest.approx(-0.5)
    assert c["total"] == pytest.approx(7.5)
    assert c["win_rate"] == pytest.approx(200 / 3)
    assert c["largest_gain"] == 5.0 and c["largest_loss"] == -2.0


def test_pnl_composition_with_no_history():
    c = summarize_pnl_composition([], [])
    assert c["total"] == 0 and c["win_rate"] is None
    assert c["largest_gain"] is None and c["largest_loss"] is None
