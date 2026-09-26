from datetime import datetime, timedelta

import pytest

from analytics.order_history import slippage_pct, summarize_orders

NOW = datetime(2026, 9, 26, 12, 30)


def order(status="FILLED", type_="MARKET", total=100.0, slip=0.1, fill_seconds=0.5, hours_ago=1.0, symbol="BTCUSDT", id_=1):
    filled = status in ("FILLED", "PARTIALLY_FILLED")
    return {
        "id": id_, "symbol": symbol, "type": type_, "status": status, "total": total,
        "slippage_pct": slip if filled else None,
        "cost": total * slip / 100.0 if filled else None,
        "fill_seconds": fill_seconds if filled else None,
        "completed": NOW - timedelta(hours=hours_ago),
    }


def test_slippage_is_positive_when_the_fill_costs_money():
    assert slippage_pct("BUY", 100.0, 100.5) == pytest.approx(0.5)
    assert slippage_pct("SELL", 100.0, 99.5) == pytest.approx(0.5)
    assert slippage_pct("SELL", 100.0, 100.5) == pytest.approx(-0.5)
    assert slippage_pct("BUY", 0.0, 100.0) is None


def test_empty_history():
    s = summarize_orders([], NOW)
    assert s["counts"]["all"] == 0 and s["fill_rate_pct"] is None
    assert s["avg_slippage_pct"] is None and s["worst_fill"] is None and s["series"] == []


def test_headline_figures():
    orders = [
        order(slip=0.2, fill_seconds=1.0, id_=1),
        order(type_="TAKE_PROFIT_MARKET", slip=-0.1, fill_seconds=3600.0, total=200.0, id_=2),
        order(status="EXPIRED", id_=3),
        order(status="REJECTED", id_=4),
    ]
    s = summarize_orders(orders, NOW)
    assert s["counts"] == {"all": 4, "filled": 2, "partial": 0, "cancelled": 0, "rejected": 1, "expired": 1}
    assert s["fill_rate_pct"] == pytest.approx(50.0)
    assert s["notional"] == pytest.approx(500.0)
    assert s["avg_slippage_pct"] == pytest.approx(0.05)
    assert s["cost_impact"] == pytest.approx(0.2 - 0.2)
    assert s["slippage_by_type"] == {"MARKET": pytest.approx(0.2), "TAKE_PROFIT_MARKET": pytest.approx(-0.1)}
    assert s["worst_fill"]["id"] == 1
    assert s["market_fill_seconds"] == pytest.approx(1.0)
    assert s["slowest_fill_seconds"] == pytest.approx(3600.0)


def test_series_has_a_slippage_line_per_type():
    orders = [
        order(hours_ago=2.5, slip=0.2),
        order(hours_ago=2.4, slip=0.4),
        order(type_="TAKE_PROFIT_MARKET", hours_ago=0.2, slip=0.1),
    ]
    s = summarize_orders(orders, NOW)
    assert s["bucket"] == "hour"
    assert [p["orders"] for p in s["series"]] == [2, 0, 1]
    assert s["series"][0]["slip_MARKET"] == pytest.approx(0.3)
    assert s["series"][0]["slip_TAKE_PROFIT_MARKET"] is None
    assert s["series"][2]["slip_TAKE_PROFIT_MARKET"] == pytest.approx(0.1)
