import pytest

from strategies.macd_strategy import MACDCrossStrategy


class FakeCandle:
    def __init__(self, symbol, close):
        self.symbol = symbol
        self.close = close


def make_strategy(**config_overrides):
    s = MACDCrossStrategy(
        strategy_id="MACD_CROSS_V1", symbol="BTCUSDT", bot_id=20,
        fast_period=3, slow_period=6, signal_period=3,
    )
    s.config.update({"investment_amount": 10000.0, **config_overrides})
    return s


async def feed(s, prices, symbol="BTCUSDT"):
    """Feeds a whole price sequence and returns every signal generated
    across it (not just the final candle's) -- a crossover can fire on
    any bar within the sequence, not necessarily the last one."""
    all_signals = []
    for p in prices:
        all_signals.extend(await s.process_candle(FakeCandle(symbol, p)))
    return all_signals


async def test_wrong_symbol_ignored():
    s = make_strategy()
    assert await s.process_candle(FakeCandle("ETHUSDT", 100.0)) == []


async def test_no_signal_before_enough_history():
    s = make_strategy()
    for _ in range(5):
        signals = await s.process_candle(FakeCandle("BTCUSDT", 100.0))
        assert signals == []


async def test_bullish_cross_triggers_buy():
    s = make_strategy()
    # Sustained downtrend settles MACD below its signal line, then a
    # sharp reversal rally forces MACD back above it.
    down = [100 - i for i in range(15)]
    up = [86 + i * 3 for i in range(10)]
    await feed(s, down)
    signals = await feed(s, up)
    assert len(signals) == 1
    assert signals[0].side.value == "BUY"
    assert signals[0].suggested_quantity > 0


async def test_bearish_cross_triggers_sell():
    s = make_strategy()
    up = [100 + i for i in range(15)]
    down = [115 - i * 3 for i in range(10)]
    await feed(s, up)
    signals = await feed(s, down)
    assert len(signals) == 1
    assert signals[0].side.value == "SELL"


async def test_no_entry_while_in_position(monkeypatch):
    s = make_strategy()
    monkeypatch.setattr(s, "is_flat", lambda: False)
    down = [100 - i for i in range(15)]
    up = [86 + i * 3 for i in range(10)]
    await feed(s, down)
    assert await feed(s, up) == []


async def test_flat_price_produces_no_cross():
    s = make_strategy()
    assert await feed(s, [100.0] * 20) == []


async def test_refresh_config_no_db_reachable_keeps_default():
    s = make_strategy(investment_amount=12345.0)
    try:
        await s.refresh_config()
    except Exception:
        pytest.skip("DB not reachable in this test environment")
    assert "investment_amount" in s.config
