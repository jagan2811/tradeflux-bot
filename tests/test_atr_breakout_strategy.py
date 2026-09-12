import pytest

from strategies.atr_breakout_strategy import ATRBreakoutStrategy


class FakeCandle:
    def __init__(self, symbol, high, low, close):
        self.symbol = symbol
        self.high = high
        self.low = low
        self.close = close


def make_strategy(channel_period=5, atr_period=5, atr_multiplier=2.0, **config_overrides):
    s = ATRBreakoutStrategy(
        strategy_id="ATR_BREAKOUT_V1", symbol="BTCUSDT", bot_id=24,
        channel_period=channel_period, atr_period=atr_period, atr_multiplier=atr_multiplier,
    )
    s.config.update({"investment_amount": 10000.0, **config_overrides})
    return s


async def feed_quiet(s, price=100.0, candles=10, symbol="BTCUSDT"):
    for _ in range(candles):
        await s.process_candle(FakeCandle(symbol, price + 0.05, price - 0.05, price))


async def test_wrong_symbol_ignored():
    s = make_strategy()
    assert await s.process_candle(FakeCandle("ETHUSDT", 101, 99, 100)) == []


async def test_no_signal_before_enough_history():
    s = make_strategy()
    for _ in range(3):
        signals = await s.process_candle(FakeCandle("BTCUSDT", 101, 99, 100))
        assert signals == []


async def test_expanding_breakout_above_channel_triggers_buy_with_atr_stops():
    s = make_strategy()
    await feed_quiet(s)
    # A big-range breakout candle both clears the recent quiet channel AND
    # expands ATR well past its own average.
    signals = await s.process_candle(FakeCandle("BTCUSDT", 115.0, 99.0, 114.0))
    assert len(signals) == 1
    sig = signals[0]
    assert sig.side.value == "BUY"
    assert sig.stop_loss_price < sig.suggested_price < sig.take_profit_price


async def test_breakout_during_contracting_volatility_is_skipped():
    s = make_strategy()
    await feed_quiet(s)
    # Closes just above the channel high, but with the SAME tight range
    # as every quiet candle before it -- ATR never expands, so this
    # should be treated as a likely fakeout rather than traded.
    signals = await s.process_candle(FakeCandle("BTCUSDT", 100.05, 99.95, 100.06))
    assert signals == []


async def test_no_entry_while_in_position(monkeypatch):
    s = make_strategy()
    monkeypatch.setattr(s, "is_flat", lambda: False)
    await feed_quiet(s)
    assert await s.process_candle(FakeCandle("BTCUSDT", 115.0, 99.0, 114.0)) == []
