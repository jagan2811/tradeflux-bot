from datetime import datetime, timedelta

import pytest

from analytics.portfolio_analytics import (
    MIN_RETURNS_FOR_RATIOS, build_daily_series, compute_portfolio_analytics, ledger_value_at, mark_to_market, price_at,
)

T0 = datetime(2026, 9, 1, 12, 0, 0)


def daily_points(values, start=T0):
    return [(start + timedelta(days=i), v) for i, v in enumerate(values)]


def test_series_has_start_each_midnight_and_end():
    end = T0 + timedelta(days=2, hours=3)  # Sep 3, 15:00
    events = [(T0 + timedelta(hours=2), 10.0), (T0 + timedelta(days=1, hours=1), -4.0)]
    pts = build_daily_series(T0, 1000.0, end, 1009.0, events)
    assert [p[0] for p in pts] == [T0, datetime(2026, 9, 2), datetime(2026, 9, 3), end]
    # Sep 2 midnight includes only the first event; Sep 3 includes both.
    assert [p[1] for p in pts] == [1000.0, 1010.0, 1006.0, 1009.0]


def test_series_ignores_events_outside_the_window():
    end = T0 + timedelta(hours=5)
    pts = build_daily_series(T0, 1000.0, end, 1000.0, [(T0 - timedelta(hours=1), 50.0)])
    assert pts == [(T0, 1000.0), (end, 1000.0)]


def test_mark_to_market_values_positions_open_at_each_point():
    t1, t2, t3 = T0, T0 + timedelta(hours=1), T0 + timedelta(hours=2)
    points = [(t1, 1000.0), (t2, 1000.0), (t3, 995.0)]
    positions = [
        # open throughout: LONG 2 @ 100
        {"symbol": "A", "side": "LONG", "size": 2.0, "entry": 100.0, "opened_at": t1 - timedelta(hours=1), "closed_at": None},
        # SHORT 1 @ 50, closed before t2
        {"symbol": "B", "side": "SHORT", "size": 1.0, "entry": 50.0, "opened_at": t1 - timedelta(hours=1), "closed_at": t1 + timedelta(minutes=30)},
        # opens after t2 -- not counted at t1 or t2
        {"symbol": "A", "side": "LONG", "size": 5.0, "entry": 100.0, "opened_at": t2 + timedelta(minutes=5), "closed_at": None},
    ]
    closes = {"A": [(t1, 103.0), (t2, 98.0)], "B": [(t1, 45.0)]}
    marked = mark_to_market(points, positions, closes)
    assert marked[0] == (t1, 1000.0 + 2 * 3.0 + 1 * 5.0)   # A +6, short B +5
    assert marked[1] == (t2, 1000.0 + 2 * -2.0)            # only the first A position
    assert marked[2] == (t3, 995.0)                         # last point untouched


def test_mark_to_market_skips_symbols_without_prices():
    points = [(T0, 100.0), (T0 + timedelta(hours=1), 100.0)]
    positions = [{"symbol": "X", "side": "LONG", "size": 1.0, "entry": 1.0, "opened_at": T0 - timedelta(hours=1), "closed_at": None}]
    assert mark_to_market(points, positions, {}) == points


def test_price_carries_forward_across_gaps():
    prices = [(T0, 100.0), (T0 + timedelta(days=3), 130.0)]
    assert price_at(prices, T0 + timedelta(days=1)) == 100.0
    assert price_at(prices, T0 + timedelta(days=5)) == 130.0
    assert price_at(prices, T0 - timedelta(days=1)) == 100.0  # before start -> first known
    assert price_at([], T0) is None


def test_short_history_reports_totals_but_withholds_ratios_and_cagr():
    pts = daily_points([10_000, 10_200, 10_150])
    btc = daily_points([100.0, 101.0, 102.0])
    eth = daily_points([10.0, 10.0, 11.0])
    r = compute_portfolio_analytics(pts, btc, eth, fees=5.0, funding=0.0)
    assert r["portfolio"]["total_return_pct"] == pytest.approx(1.5)
    assert r["bitcoin"]["total_return_pct"] == pytest.approx(2.0)
    assert r["index_total_return_pct"] == pytest.approx(0.6 * 2.0 + 0.4 * 10.0)
    assert r["values"]["growth_portfolio"] == pytest.approx(10_150)
    for key in ("annualised_pct", "volatility_pct", "sharpe"):
        assert r["portfolio"][key] is None
    assert r["beta"] is None and r["alpha_pct"] is None and r["tracking_error_pct"] is None
    assert r["attribution"]["market_pct"] is None and r["attribution"]["selection_pct"] is None


def test_max_drawdown_is_peak_to_trough():
    r = compute_portfolio_analytics(daily_points([100, 120, 90, 110]), [], [], 0.0, 0.0)
    assert r["portfolio"]["max_drawdown_pct"] == pytest.approx(-25.0)


def test_missing_benchmark_data_leaves_benchmark_fields_empty():
    r = compute_portfolio_analytics(daily_points([100, 101]), [], [], 0.0, 0.0)
    assert r["bitcoin"]["total_return_pct"] is None
    assert r["growth"][-1]["bitcoin"] is None and r["growth"][-1]["index"] is None


def test_portfolio_that_mirrors_2x_btc_has_beta_2_and_no_alpha():
    n = MIN_RETURNS_FOR_RATIOS + 1
    btc_moves = [0.01, -0.02, 0.015, 0.005, -0.01] * 4
    btc, port = [100.0], [10_000.0]
    for m in btc_moves[: n - 1]:
        btc.append(btc[-1] * (1 + m))
        port.append(port[-1] * (1 + 2 * m))
    r = compute_portfolio_analytics(daily_points(port), daily_points(btc), daily_points(btc), 0.0, 0.0)
    assert r["beta"] == pytest.approx(2.0)
    assert r["portfolio"]["volatility_pct"] == pytest.approx(2 * r["bitcoin"]["volatility_pct"])
    assert r["portfolio"]["sharpe"] is not None
    # Compounding makes 2x daily returns != exactly 2x the total, so alpha is
    # small but not zero -- it just shouldn't be meaningful.
    assert abs(r["alpha_pct"]) < 0.5


def test_cagr_appears_once_history_is_long_enough():
    pts = [(T0, 10_000.0), (T0 + timedelta(days=365), 11_000.0)]
    r = compute_portfolio_analytics(pts, [], [], 0.0, 0.0)
    assert r["portfolio"]["annualised_pct"] == pytest.approx(10.0)


def test_monthly_returns_chain_month_end_values():
    pts = [(datetime(2026, 8, 20), 100.0), (datetime(2026, 8, 31), 110.0),
           (datetime(2026, 9, 15), 99.0), (datetime(2026, 9, 30), 104.5)]
    m = compute_portfolio_analytics(pts, [], [], 0.0, 0.0)["monthly"]
    assert [round(x["return_pct"], 6) for x in m["months"]] == [10.0, -5.0]
    assert m["years"][0]["return_pct"] == pytest.approx(4.5)
    assert m["years"][0]["up"] == 1
    assert m["best"]["month"] == 8 and m["worst"]["month"] == 9
    assert m["positive_months"] == 1 and m["total_months"] == 2


def test_attribution_costs_and_gross_add_back_to_total():
    r = compute_portfolio_analytics(daily_points([10_000, 10_100]), [], [], fees=20.0, funding=-5.0)
    a = r["attribution"]
    assert a["costs_pct"] == pytest.approx(-0.25)
    assert a["gross_pct"] + a["costs_pct"] == pytest.approx(a["total_pct"])


def test_attribution_splits_gross_into_market_and_selection_with_enough_history():
    moves = [0.01, -0.005, 0.02, -0.01, 0.004] * 4
    btc, port = [100.0], [10_000.0]
    for m in moves[:MIN_RETURNS_FOR_RATIOS]:
        btc.append(btc[-1] * (1 + m))
        port.append(port[-1] * (1 + m + 0.001))
    a = compute_portfolio_analytics(daily_points(port), daily_points(btc), daily_points(btc), 10.0, 0.0)["attribution"]
    assert a["market_pct"] + a["selection_pct"] == pytest.approx(a["gross_pct"])


def test_ledger_value_at_counts_prior_events_and_positions_open_then():
    t = T0 + timedelta(hours=5)
    events = [(T0 + timedelta(hours=1), 12.0), (T0 + timedelta(hours=2), -0.5), (t, 100.0), (t + timedelta(hours=1), 7.0)]
    positions = [
        # open at t: LONG 2 @ 10, price 11 -> +2
        {"symbol": "A", "side": "LONG", "size": 2.0, "entry": 10.0, "opened_at": T0, "closed_at": None},
        # open at t: SHORT 1 @ 50, price 52 -> -2 (closed later)
        {"symbol": "B", "side": "SHORT", "size": 1.0, "entry": 50.0, "opened_at": T0, "closed_at": t + timedelta(hours=1)},
        # already closed by t
        {"symbol": "A", "side": "LONG", "size": 9.0, "entry": 1.0, "opened_at": T0, "closed_at": t},
        # opened after t
        {"symbol": "A", "side": "LONG", "size": 9.0, "entry": 1.0, "opened_at": t + timedelta(minutes=1), "closed_at": None},
        # open at t but no price known -> flat
        {"symbol": "C", "side": "LONG", "size": 5.0, "entry": 3.0, "opened_at": T0, "closed_at": None},
    ]
    value = ledger_value_at(t, 1000.0, events, positions, {"A": 11.0, "B": 52.0})
    # events strictly before t: +12 - 0.5; positions: +2 - 2
    assert value == pytest.approx(1011.5)


def test_ledger_value_before_any_activity_is_the_starting_balance():
    assert ledger_value_at(T0, 1000.0, [(T0 + timedelta(hours=1), 5.0)], [], {}) == 1000.0
