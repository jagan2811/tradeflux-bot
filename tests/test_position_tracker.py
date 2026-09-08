from core.models.enums import OrderSide
from execution.position_tracker import PositionTracker


def test_opening_long_sets_avg_entry_price():
    tracker = PositionTracker()
    tracker.update_on_fill("BTCUSDT", OrderSide.BUY, 1.0, 100.0)
    pos = tracker.get_position("BTCUSDT")
    assert pos.size == 1.0
    assert pos.average_entry_price == 100.0


def test_adding_to_long_computes_vwap():
    tracker = PositionTracker()
    tracker.update_on_fill("BTCUSDT", OrderSide.BUY, 1.0, 100.0)
    tracker.update_on_fill("BTCUSDT", OrderSide.BUY, 1.0, 200.0)
    pos = tracker.get_position("BTCUSDT")
    assert pos.size == 2.0
    assert pos.average_entry_price == 150.0


def test_closing_long_at_profit_realizes_pnl():
    tracker = PositionTracker()
    tracker.update_on_fill("BTCUSDT", OrderSide.BUY, 1.0, 100.0)
    tracker.update_on_fill("BTCUSDT", OrderSide.SELL, 1.0, 110.0)
    pos = tracker.get_position("BTCUSDT")
    assert pos.size == 0.0
    assert pos.realized_pnl == 10.0


def test_closing_short_at_profit_realizes_pnl():
    tracker = PositionTracker()
    tracker.update_on_fill("BTCUSDT", OrderSide.SELL, 1.0, 100.0)
    tracker.update_on_fill("BTCUSDT", OrderSide.BUY, 1.0, 90.0)
    pos = tracker.get_position("BTCUSDT")
    assert pos.size == 0.0
    assert pos.realized_pnl == 10.0


def test_mark_to_market_unrealized_pnl_for_long():
    tracker = PositionTracker()
    tracker.update_on_fill("BTCUSDT", OrderSide.BUY, 1.0, 100.0)
    tracker.update_mark_price("BTCUSDT", 120.0)
    assert tracker.get_position("BTCUSDT").unrealized_pnl == 20.0


def test_flipping_long_to_short_realizes_and_reopens():
    tracker = PositionTracker()
    tracker.update_on_fill("BTCUSDT", OrderSide.BUY, 1.0, 100.0)
    tracker.update_on_fill("BTCUSDT", OrderSide.SELL, 1.5, 110.0)  # closes 1.0, opens 0.5 short
    pos = tracker.get_position("BTCUSDT")
    assert pos.size == -0.5
    assert pos.average_entry_price == 110.0
    assert pos.realized_pnl == 10.0
