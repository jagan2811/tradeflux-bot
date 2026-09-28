from datetime import datetime, timedelta

import pytest

from analytics.trade_history import fill_realized_pnl, pick_bucket, summarize_fills

NOW = datetime(2026, 9, 26, 12, 30)


def fill(symbol="BTCUSDT", side="BUY", role="Entry", total=100.0, fee=0.05, pnl=None, hours_ago=1.0):
    return {"symbol": symbol, "side": side, "role": role, "total": total, "fee": fee,
            "realized_pnl": pnl, "time": NOW - timedelta(hours=hours_ago)}


def test_exit_pnl_follows_position_direction():
    assert fill_realized_pnl("LONG", 100.0, 110.0, 2.0) == pytest.approx(20.0)
    assert fill_realized_pnl("SHORT", 100.0, 110.0, 2.0) == pytest.approx(-20.0)


def test_bucket_widens_with_span():
    assert pick_bucket(timedelta(hours=20)) == "hour"
    assert pick_bucket(timedelta(days=30)) == "day"
    assert pick_bucket(timedelta(days=200)) == "month"


def test_empty_history():
    s = summarize_fills([], NOW)
    assert s["counts"]["all"] == 0 and s["series"] == [] and s["pairs"] == []
    assert s["fee_rate_pct"] is None and s["profitable_exits_pct"] is None and s["best_fill"] is None


def test_headline_figures():
    fills = [
        fill(total=200.0, fee=0.1, hours_ago=5),
        fill(side="SELL", role="Exit", total=210.0, fee=0.1, pnl=10.0, hours_ago=4),
        fill(symbol="ETHUSDT", total=100.0, fee=0.05, hours_ago=3),
        fill(symbol="ETHUSDT", side="SELL", role="Exit", total=96.0, fee=0.05, pnl=-4.0, hours_ago=2),
    ]
    s = summarize_fills(fills, NOW)
    assert s["counts"] == {"all": 4, "buy": 2, "sell": 2, "entry": 2, "exit": 2}
    assert s["volume"] == pytest.approx(606.0)
    assert s["fees"] == pytest.approx(0.3)
    assert s["gross_realized_pnl"] == pytest.approx(6.0)
    # No entry_fee_share given: only the exits' own fees come off.
    assert s["realized_pnl"] == pytest.approx(5.85)
    assert s["profitable_exits_pct"] == pytest.approx(50.0)
    assert s["best_fill"] == {"symbol": "BTCUSDT", "pnl": pytest.approx(9.9)}
    assert s["worst_fill"] == {"symbol": "ETHUSDT", "pnl": pytest.approx(-4.05)}
    assert s["largest_fill"] == pytest.approx(210.0)
    assert [p["symbol"] for p in s["pairs"]] == ["BTCUSDT", "ETHUSDT"]
    assert s["top_pair_share_pct"] == pytest.approx(410.0 / 606.0 * 100.0)


def test_series_is_zero_filled_hourly_through_now():
    s = summarize_fills([fill(hours_ago=3.2, total=50.0), fill(hours_ago=3.1, total=25.0)], NOW)
    assert s["bucket"] == "hour"
    # 09:00 (both fills), 10:00, 11:00, 12:00
    assert [p["fills"] for p in s["series"]] == [2, 0, 0, 0]
    assert s["series"][0]["volume"] == pytest.approx(75.0)
    assert s["busiest"]["time"] == "2026-09-26T09:00:00Z"


def test_monthly_series_crosses_year_end():
    now = datetime(2027, 2, 10)
    old = {**fill(), "time": datetime(2026, 7, 5)}
    s = summarize_fills([old], now)
    assert s["bucket"] == "month"
    assert s["series"][0]["time"] == "2026-07-01T00:00:00Z"
    assert s["series"][-1]["time"] == "2027-02-01T00:00:00Z"
    assert len(s["series"]) == 8


def test_realised_pnl_is_net_of_both_legs_fees_and_fees_are_split():
    """Matches the Dashboard's P&L Composition: gross minus the exit fee and
    the exit's share of the opening fee. Fees split by closed/open position."""
    fills = [
        {**fill(fee=0.2), "has_position": True, "position_open": False},                        # closed trade's entry
        {**fill(side="SELL", role="Exit", fee=0.3, pnl=10.0), "entry_fee_share": 0.2,
         "has_position": True, "position_open": False},
        {**fill(symbol="ETHUSDT", fee=0.4), "has_position": True, "position_open": True},       # still open
        {**fill(symbol="SOLUSDT", fee=0.1)},                                                     # no position
    ]
    s = summarize_fills(fills, NOW)
    assert s["gross_realized_pnl"] == pytest.approx(10.0)
    assert s["trade_fees"] == pytest.approx(0.5)
    assert s["realized_pnl"] == pytest.approx(9.5)
    assert s["fees"] == pytest.approx(1.0)
    assert (s["fees_closed"], s["fees_open"], s["fees_other"]) == (pytest.approx(0.5), pytest.approx(0.4), pytest.approx(0.1))
