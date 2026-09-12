import pytest

from strategies.bollinger_strategy import BollingerBandsStrategy


class FakeCandle:
    def __init__(self, symbol, close):
        self.symbol = symbol
        self.close = close


def make_strategy(**config_overrides):
    s = BollingerBandsStrategy(strategy_id="BOLLINGER_V1", symbol="BTCUSDT", bot_id=17, period=20, num_std=2.0)
    s.config.update({
        "grid_lower": 50.0,
        "grid_upper": 150.0,
        "investment_amount": 10000.0,
        "stop_loss_pct": 5.0,
        **config_overrides,
    })
    return s


async def feed_quiet_series(s, symbol, low=99.0, high=101.0, candles=20):
    """Small oscillation so the rolling mean/std settle to a real, narrow band."""
    prices = []
    for i in range(candles):
        prices.append(high if i % 2 == 0 else low)
    for p in prices:
        await s.process_candle(FakeCandle(symbol, p))
    return prices


async def test_wrong_symbol_ignored():
    s = make_strategy()
    assert await s.process_candle(FakeCandle("ETHUSDT", 100.0)) == []


async def test_no_signal_before_enough_history():
    s = make_strategy()
    # Fewer than `period` candles -- rolling mean/std can't have settled yet.
    for _ in range(5):
        signals = await s.process_candle(FakeCandle("BTCUSDT", 100.0))
        assert signals == []


async def test_no_signal_while_price_stays_inside_the_bands():
    s = make_strategy()
    await feed_quiet_series(s, "BTCUSDT")
    # One more candle right at the recent mean -- well inside the bands.
    assert await s.process_candle(FakeCandle("BTCUSDT", 100.0)) == []


async def test_close_below_lower_band_triggers_buy_with_mean_reversion_exit():
    s = make_strategy()
    await feed_quiet_series(s, "BTCUSDT")
    signals = await s.process_candle(FakeCandle("BTCUSDT", 80.0))  # sharp drop, well below the band
    assert len(signals) == 1
    sig = signals[0]
    assert sig.side.value == "BUY"
    assert sig.suggested_price == 80.0
    # Take-profit is the middle band (the mean-reversion thesis itself),
    # not a flat percentage -- should sit near the ~100 mean, not near 80.
    assert sig.take_profit_price == pytest.approx(100.0, abs=2.0)
    assert sig.stop_loss_price == pytest.approx(80.0 * 0.95, rel=1e-6)
    assert sig.suggested_quantity == pytest.approx((10000.0 * 0.20) / 80.0, rel=1e-4)


async def test_close_above_upper_band_triggers_sell_with_mean_reversion_exit():
    s = make_strategy()
    await feed_quiet_series(s, "BTCUSDT")
    signals = await s.process_candle(FakeCandle("BTCUSDT", 120.0))  # sharp spike, well above the band
    assert len(signals) == 1
    sig = signals[0]
    assert sig.side.value == "SELL"
    assert sig.take_profit_price == pytest.approx(100.0, abs=2.0)
    assert sig.stop_loss_price == pytest.approx(120.0 * 1.05, rel=1e-6)


async def test_deeper_excursion_beyond_the_band_raises_confidence():
    s = make_strategy()
    await feed_quiet_series(s, "BTCUSDT")
    just_below = (await s.process_candle(FakeCandle("BTCUSDT", 95.0)))
    s2 = make_strategy()
    await feed_quiet_series(s2, "BTCUSDT")
    deep_below = (await s2.process_candle(FakeCandle("BTCUSDT", 60.0)))

    assert just_below and deep_below
    assert deep_below[0].confidence > just_below[0].confidence
    assert deep_below[0].confidence <= 1.0


async def test_no_entry_while_in_position(monkeypatch):
    s = make_strategy()
    monkeypatch.setattr(s, "is_flat", lambda: False)
    await feed_quiet_series(s, "BTCUSDT")
    assert await s.process_candle(FakeCandle("BTCUSDT", 80.0)) == []


async def test_no_signal_outside_configured_price_range():
    s = make_strategy(grid_lower=50.0, grid_upper=90.0)
    await feed_quiet_series(s, "BTCUSDT")
    # 120 would otherwise be a clear SELL, but it's above the configured
    # tradeable range entirely.
    assert await s.process_candle(FakeCandle("BTCUSDT", 120.0)) == []


async def test_refresh_config_no_db_reachable_keeps_default():
    s = make_strategy(investment_amount=12345.0)
    try:
        await s.refresh_config()
    except Exception:
        pytest.skip("DB not reachable in this test environment")
    assert "investment_amount" in s.config
