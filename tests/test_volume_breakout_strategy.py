import pytest

from strategies.volume_breakout_strategy import VolumeBreakoutStrategy


class FakeCandle:
    def __init__(self, symbol, close, volume):
        self.symbol = symbol
        self.close = close
        self.volume = volume


def make_strategy(lookback_period=5, volume_sma_period=5, volume_multiplier=1.5, **config_overrides):
    s = VolumeBreakoutStrategy(
        strategy_id="VOLUME_BREAKOUT_V1", symbol="BTCUSDT", bot_id=23,
        lookback_period=lookback_period, volume_sma_period=volume_sma_period,
        volume_multiplier=volume_multiplier,
    )
    s.config.update({"investment_amount": 10000.0, **config_overrides})
    return s


async def feed_flat(s, price=100.0, volume=10.0, candles=10, symbol="BTCUSDT"):
    for _ in range(candles):
        await s.process_candle(FakeCandle(symbol, price, volume))


async def test_wrong_symbol_ignored():
    s = make_strategy()
    assert await s.process_candle(FakeCandle("ETHUSDT", 100.0, 10.0)) == []


async def test_no_signal_before_enough_history():
    s = make_strategy()
    for _ in range(3):
        signals = await s.process_candle(FakeCandle("BTCUSDT", 100.0, 10.0))
        assert signals == []


async def test_breakout_high_with_volume_spike_triggers_buy():
    s = make_strategy()
    await feed_flat(s)
    signals = await s.process_candle(FakeCandle("BTCUSDT", 110.0, 50.0))
    assert len(signals) == 1
    assert signals[0].side.value == "BUY"


async def test_breakout_without_volume_confirmation_is_skipped():
    s = make_strategy()
    await feed_flat(s)
    # Same price breakout, but ordinary volume -- must NOT trade without
    # the volume confirmation this strategy exists to require.
    assert await s.process_candle(FakeCandle("BTCUSDT", 110.0, 10.0)) == []


async def test_breakdown_low_with_volume_spike_triggers_sell():
    s = make_strategy()
    await feed_flat(s)
    signals = await s.process_candle(FakeCandle("BTCUSDT", 90.0, 50.0))
    assert len(signals) == 1
    assert signals[0].side.value == "SELL"


async def test_no_entry_while_in_position(monkeypatch):
    s = make_strategy()
    monkeypatch.setattr(s, "is_flat", lambda: False)
    await feed_flat(s)
    assert await s.process_candle(FakeCandle("BTCUSDT", 110.0, 50.0)) == []
