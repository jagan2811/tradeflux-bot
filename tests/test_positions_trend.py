from datetime import datetime, timedelta

import pytest

from analytics.positions_trend import bucket_ends, build_positions_trend, change_pct

T0 = datetime(2026, 9, 28, 12, 0)


def pos(symbol="BTCUSDT", side="LONG", size=1.0, entry=100.0, opened_min=0, closed_min=None):
    return {"symbol": symbol, "side": side, "size": size, "entry": entry,
            "opened_at": T0 + timedelta(minutes=opened_min),
            "closed_at": None if closed_min is None else T0 + timedelta(minutes=closed_min)}


def at(minutes):
    return T0 + timedelta(minutes=minutes)


def test_positions_count_only_while_open_and_are_marked_to_the_bucket_close():
    buckets = [at(15), at(30), at(45)]
    closes = {"BTCUSDT": {at(15): 101.0, at(45): 98.0}, "ETHUSDT": {at(30): 52.0}}
    trend = build_positions_trend(
        [pos(opened_min=5), pos("ETHUSDT", side="SHORT", size=2.0, entry=50.0, opened_min=20, closed_min=40)],
        closes, buckets,
    )
    assert [p["open_positions"] for p in trend] == [1, 2, 1]
    # 30: BTC carries 101 forward; ETH short 2 @ 50 marked at 52 -> -4
    assert trend[1]["unrealized_pnl"] == pytest.approx(1.0 - 4.0)
    assert trend[1]["notional"] == pytest.approx(101.0 + 104.0)
    assert trend[2]["unrealized_pnl"] == pytest.approx(-2.0)


def test_unpriced_position_is_flat_until_a_close_arrives():
    trend = build_positions_trend([pos(opened_min=0)], {}, [at(15)], initial_closes=None)
    assert trend[0]["unrealized_pnl"] == 0.0 and trend[0]["notional"] == pytest.approx(100.0)
    seeded = build_positions_trend([pos(opened_min=0)], {}, [at(15)], initial_closes={"BTCUSDT": 103.0})
    assert seeded[0]["unrealized_pnl"] == pytest.approx(3.0)


def test_bucket_ends_align_to_step_and_finish_at_now():
    ends = bucket_ends(datetime(2026, 9, 28, 12, 7), datetime(2026, 9, 28, 12, 50), 900)
    assert ends == [at(15), at(30), at(45), datetime(2026, 9, 28, 12, 50)]


def test_change_pct():
    pts = [{"notional": 200.0}, {"notional": 250.0}]
    assert change_pct(pts, "notional") == pytest.approx(25.0)
    assert change_pct([{"notional": 0.0}, {"notional": 5.0}], "notional") is None
