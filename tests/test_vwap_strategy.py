import pytest
from datetime import datetime, timezone

from strategies.vwap_strategy import VWAPReversionStrategy


class FakeCandle:
    def __init__(self, symbol, high, low, close, volume, timestamp):
        self.symbol = symbol
        self.high = high
        self.low = low
        self.close = close
        self.volume = volume
        self.timestamp = timestamp


def make_strategy(**config_overrides):
    s = VWAPReversionStrategy(
        strategy_id="VWAP_REVERSION_V1", symbol="BTCUSDT", bot_id=21, deviation_pct=0.5,
    )
    s.config.update({
        "grid_lower": 50.0, "grid_upper": 150.0,
        "investment_amount": 10000.0, "stop_loss_pct": 5.0,
        **config_overrides,
    })
    return s


def _ts(minute: int):
    return datetime(2026, 1, 1, 0, minute, tzinfo=timezone.utc)


async def feed_session(s, price=100.0, candles=20, symbol="BTCUSDT", volume=10.0):
    for i in range(candles):
        await s.process_candle(FakeCandle(symbol, price, price, price, volume, _ts(i)))


async def test_wrong_symbol_ignored():
    s = make_strategy()
    assert await s.process_candle(FakeCandle("ETHUSDT", 100, 100, 100, 10, _ts(0))) == []


async def test_no_signal_while_price_sits_at_vwap():
    s = make_strategy()
    await feed_session(s)
    signals = await s.process_candle(FakeCandle("BTCUSDT", 100, 100, 100, 10, _ts(21)))
    assert signals == []


async def test_price_far_below_vwap_triggers_buy_with_vwap_exit():
    s = make_strategy()
    await feed_session(s)
    signals = await s.process_candle(FakeCandle("BTCUSDT", 90, 90, 90, 10, _ts(21)))
    assert len(signals) == 1
    sig = signals[0]
    assert sig.side.value == "BUY"
    assert sig.take_profit_price == pytest.approx(100.0, abs=1.0)
    assert sig.stop_loss_price < sig.suggested_price


async def test_price_far_above_vwap_triggers_sell():
    s = make_strategy()
    await feed_session(s)
    signals = await s.process_candle(FakeCandle("BTCUSDT", 110, 110, 110, 10, _ts(21)))
    assert len(signals) == 1
    assert signals[0].side.value == "SELL"


async def test_no_entry_while_in_position(monkeypatch):
    s = make_strategy()
    monkeypatch.setattr(s, "is_flat", lambda: False)
    await feed_session(s)
    assert await s.process_candle(FakeCandle("BTCUSDT", 90, 90, 90, 10, _ts(21))) == []


async def test_vwap_resets_on_a_new_utc_session():
    s = make_strategy()
    await feed_session(s, price=100.0, candles=5)
    next_day = datetime(2026, 1, 2, 0, 0, tzinfo=timezone.utc)
    vwap = s._update_vwap(FakeCandle("BTCUSDT", 200, 200, 200, 10, next_day))
    # A fresh session must not carry yesterday's cumulative average
    # forward -- the new bar alone should define today's VWAP so far.
    assert vwap == pytest.approx(200.0, rel=1e-6)


async def test_no_signal_outside_configured_price_range():
    s = make_strategy(grid_lower=50.0, grid_upper=95.0)
    await feed_session(s)
    # 110 would otherwise be a clear SELL relative to VWAP, but it's
    # above the configured tradeable range entirely.
    assert await s.process_candle(FakeCandle("BTCUSDT", 110, 110, 110, 10, _ts(21))) == []
