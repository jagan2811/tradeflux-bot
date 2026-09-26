import pytest

from execution.oms.recovery import match_closing_fills


def trade(side, qty, price, fee=0.1, time=1, order_id=1, asset="USDT"):
    return {"side": side, "qty": str(qty), "price": str(price), "commission": str(fee),
            "commissionAsset": asset, "time": time, "orderId": order_id}


def test_single_take_profit_fill_closes_a_long():
    trades = [trade("BUY", 4769, 0.04567, 0.1089, 1, 11), trade("SELL", 4769, 0.04623, 0.1102, 2, 22)]
    c = match_closing_fills("LONG", 4769.0, trades)
    assert c.quantity == pytest.approx(4769.0)
    assert c.avg_price == pytest.approx(0.04623)
    assert c.fee == pytest.approx(0.1102)
    assert c.last_time_ms == 2 and c.order_ids == ["22"]


def test_split_fills_are_volume_weighted():
    trades = [trade("SELL", 15.29, 8.847, 0.05, 5, 7), trade("SELL", 26.26, 8.850, 0.09, 6, 7)]
    c = match_closing_fills("LONG", 41.55, trades)
    assert c.avg_price == pytest.approx((15.29 * 8.847 + 26.26 * 8.850) / 41.55)
    assert c.fee == pytest.approx(0.14)
    assert c.order_ids == ["7"]


def test_short_closes_with_buys_and_ignores_the_entry_sell():
    trades = [trade("SELL", 10, 100.0, time=1, order_id=1), trade("BUY", 10, 95.0, time=2, order_id=2)]
    c = match_closing_fills("SHORT", 10.0, trades)
    assert c.avg_price == pytest.approx(95.0) and c.order_ids == ["2"]


def test_partial_close_is_not_recoverable():
    assert match_closing_fills("LONG", 10.0, [trade("SELL", 4, 100.0)]) is None
    assert match_closing_fills("LONG", 10.0, []) is None


def test_fills_beyond_the_position_size_are_not_counted():
    trades = [trade("SELL", 6, 100.0, 0.6, 1, 1), trade("SELL", 10, 110.0, 1.0, 2, 2)]
    c = match_closing_fills("LONG", 10.0, trades)
    assert c.quantity == pytest.approx(10.0)
    assert c.avg_price == pytest.approx((6 * 100 + 4 * 110) / 10)
    assert c.fee == pytest.approx(0.6 + 0.4)  # only the used share of the second fill's fee


def test_non_usd_fee_is_reported_not_added():
    c = match_closing_fills("LONG", 1.0, [trade("SELL", 1, 50.0, 0.001, asset="BNB")])
    assert c.fee == 0.0 and c.non_usd_fee_assets == ["BNB"]
