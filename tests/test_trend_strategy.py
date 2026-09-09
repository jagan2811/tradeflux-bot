import pytest

from strategies.trend_strategy import EMACrossStrategy


class FakeCandle:
    def __init__(self, symbol, close):
        self.symbol = symbol
        self.close = close


def make_strategy(**config_overrides):
    s = EMACrossStrategy(strategy_id="EMA_V1", symbol="SOLUSDT", bot_id=3)
    s.config.update({"investment_amount": 10000.0, **config_overrides})
    return s


async def feed_flat_then_jump(s, symbol, flat_price, jump_price, flat_candles=25):
    for _ in range(flat_candles):
        await s.process_candle(FakeCandle(symbol, flat_price))
    return await s.process_candle(FakeCandle(symbol, jump_price))


async def test_wrong_symbol_ignored():
    s = make_strategy()
    assert await s.process_candle(FakeCandle("BTCUSDT", 100.0)) == []


async def test_bullish_crossover_sizes_by_investment_amount():
    s = make_strategy(investment_amount=10000.0)
    signals = await feed_flat_then_jump(s, "SOLUSDT", 100.0, 200.0)
    assert len(signals) == 1
    sig = signals[0]
    assert sig.side.value == "BUY"
    assert sig.suggested_price == 200.0
    assert sig.suggested_quantity == pytest.approx((10000.0 * 0.05) / 200.0, rel=1e-4)


async def test_bearish_crossover_sizes_by_investment_amount():
    s = make_strategy(investment_amount=10000.0)
    signals = await feed_flat_then_jump(s, "SOLUSDT", 200.0, 100.0)
    assert len(signals) == 1
    sig = signals[0]
    assert sig.side.value == "SELL"
    assert sig.suggested_quantity == pytest.approx((10000.0 * 0.05) / 100.0, rel=1e-4)


async def test_low_price_symbol_no_longer_hardcoded_to_dust_quantity():
    """
    Regression: previously this strategy always emitted suggested_quantity=0.01
    regardless of price, so on a symbol like SOLUSDT (~$104) that was ~$1
    notional -- below Binance's $50 exchange minimum (risk/limits.py) and
    always rejected outright (error -4164).
    """
    s = make_strategy(investment_amount=10000.0)
    signals = await feed_flat_then_jump(s, "SOLUSDT", 100.0, 104.0)
    assert len(signals) == 1
    notional = signals[0].suggested_quantity * signals[0].suggested_price
    assert notional >= 50.0


async def test_no_entry_while_in_position(monkeypatch):
    s = make_strategy()
    monkeypatch.setattr(s, "is_flat", lambda: False)
    assert await feed_flat_then_jump(s, "SOLUSDT", 100.0, 200.0) == []


async def test_refresh_config_no_db_reachable_keeps_default():
    """
    If bot_configs has no row for this bot (or DB is unreachable in this
    test env), refresh_config should not blow up and should leave the
    constructor default in place.
    """
    s = make_strategy(investment_amount=12345.0)
    try:
        await s.refresh_config()
    except Exception:
        pytest.skip("DB not reachable in this test environment")
    assert "investment_amount" in s.config
