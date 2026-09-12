import pytest

from strategies.adx_strategy import ADXTrendStrategy


class FakeCandle:
    def __init__(self, symbol, high, low, close):
        self.symbol = symbol
        self.high = high
        self.low = low
        self.close = close


def make_strategy(adx_period=3, adx_threshold=5.0, **config_overrides):
    s = ADXTrendStrategy(
        strategy_id="ADX_TREND_V1", symbol="BTCUSDT", bot_id=22,
        adx_period=adx_period, adx_threshold=adx_threshold,
    )
    s.config.update({"investment_amount": 10000.0, **config_overrides})
    return s


async def _run(s, prices, symbol="BTCUSDT"):
    signals = []
    for price in prices:
        signals.extend(await s.process_candle(FakeCandle(symbol, price + 0.5, price - 0.5, price)))
    return signals


async def feed_uptrend(s, start=100.0, step=1.0, candles=30, symbol="BTCUSDT"):
    return await _run(s, [start + i * step for i in range(candles)], symbol)


async def feed_downtrend(s, start=100.0, step=1.0, candles=30, symbol="BTCUSDT"):
    return await _run(s, [start - i * step for i in range(candles)], symbol)


async def feed_down_then_up(s, start=140.0, step=1.0, down_candles=20, up_candles=20, symbol="BTCUSDT"):
    """
    A pure monotonic trend from the very first candle establishes its
    DI dominance during warm-up, before enough history exists to check
    for a cross at all -- so no cross is ever observed within the
    window this strategy actually looks at. A real market always has
    *some* prior price action; this mirrors that by establishing a
    downtrend (minus-DI dominant) first, then reversing, so a genuine
    +DI-over--DI cross happens where the test can see it.
    """
    down = [start - i * step for i in range(down_candles)]
    bottom = down[-1]
    up = [bottom + i * step for i in range(1, up_candles + 1)]
    return await _run(s, down + up, symbol)


async def feed_up_then_down(s, start=100.0, step=1.0, up_candles=20, down_candles=20, symbol="BTCUSDT"):
    up = [start + i * step for i in range(up_candles)]
    top = up[-1]
    down = [top - i * step for i in range(1, down_candles + 1)]
    return await _run(s, up + down, symbol)


async def test_wrong_symbol_ignored():
    s = make_strategy()
    assert await s.process_candle(FakeCandle("ETHUSDT", 101, 99, 100)) == []


async def test_no_signal_before_enough_history():
    s = make_strategy()
    for _ in range(3):
        signals = await s.process_candle(FakeCandle("BTCUSDT", 101, 99, 100))
        assert signals == []


async def test_di_cross_to_bullish_after_a_downtrend_triggers_buy():
    s = make_strategy()
    signals = await feed_down_then_up(s)
    assert any(sig.side.value == "BUY" for sig in signals)


async def test_di_cross_to_bearish_after_an_uptrend_triggers_sell():
    s = make_strategy()
    signals = await feed_up_then_down(s)
    assert any(sig.side.value == "SELL" for sig in signals)


async def test_no_signal_while_adx_never_reaches_threshold():
    s = make_strategy(adx_threshold=99.0)
    assert await feed_uptrend(s) == []


async def test_no_entry_while_in_position(monkeypatch):
    s = make_strategy()
    monkeypatch.setattr(s, "is_flat", lambda: False)
    assert await feed_uptrend(s) == []
