import pytest

from strategies.confluence_strategy import TrendConfluenceStrategy


class FakeCandle:
    def __init__(self, symbol, high, low, close):
        self.symbol = symbol
        self.high = high
        self.low = low
        self.close = close


def make_strategy(**overrides):
    defaults = dict(
        ema_period=5, rsi_period=5, adx_period=3, adx_threshold=5.0,
        macd_fast=2, macd_slow=4, macd_signal=2,
        rsi_overbought=90.0, rsi_oversold=10.0,
    )
    defaults.update(overrides)
    s = TrendConfluenceStrategy(strategy_id="CONFLUENCE_V1", symbol="BTCUSDT", bot_id=25, **defaults)
    s.config.update({"investment_amount": 10000.0})
    return s


async def feed_uptrend(s, start=100.0, step=1.0, candles=40, symbol="BTCUSDT"):
    """
    A downtrend first, then a reversal into an uptrend -- a pure
    monotonic uptrend from the very first candle establishes ADX/DI
    dominance during warm-up, before this strategy's history threshold
    is even met, so its own MACD/EMA/RSI gates would be the only thing
    left to observe (ADX's own directional cross needs an actual prior
    direction to reverse away from, the same reason ADXTrendStrategy's
    own tests use this same down-then-up shape).
    """
    signals = []
    price = start + 40 * step
    for i in range(20):
        signals.extend(await s.process_candle(FakeCandle(symbol, price + 0.3, price - 0.3, price)))
        price -= step
    for i in range(candles):
        signals.extend(await s.process_candle(FakeCandle(symbol, price + 0.3, price - 0.3, price)))
        price += step
    return signals


async def feed_flat(s, price=100.0, candles=40, symbol="BTCUSDT"):
    signals = []
    for _ in range(candles):
        signals.extend(await s.process_candle(FakeCandle(symbol, price + 0.3, price - 0.3, price)))
    return signals


async def test_wrong_symbol_ignored():
    s = make_strategy()
    assert await s.process_candle(FakeCandle("ETHUSDT", 101, 99, 100)) == []


async def test_no_signal_before_enough_history():
    s = make_strategy()
    for _ in range(3):
        signals = await s.process_candle(FakeCandle("BTCUSDT", 101, 99, 100))
        assert signals == []


async def test_sustained_uptrend_eventually_triggers_buy():
    s = make_strategy()
    signals = await feed_uptrend(s)
    assert any(sig.side.value == "BUY" for sig in signals)
    for sig in signals:
        assert 0.0 < sig.confidence <= 1.0


async def test_flat_market_never_confirms_a_trend():
    s = make_strategy()
    # ADX never reaches the threshold in a flat market -- the four-way
    # confluence gate should never be satisfied.
    assert await feed_flat(s) == []


async def test_no_entry_while_in_position(monkeypatch):
    s = make_strategy()
    monkeypatch.setattr(s, "is_flat", lambda: False)
    assert await feed_uptrend(s) == []


async def test_rsi_overbought_veto_blocks_an_otherwise_qualifying_uptrend():
    # An overbought bar set to 0.0 means any RSI at all counts as
    # overbought -- this should suppress every BUY regardless of trend.
    s = make_strategy(rsi_overbought=0.0)
    assert await feed_uptrend(s) == []
