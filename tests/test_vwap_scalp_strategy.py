import pytest
from datetime import datetime, timezone

from strategies.vwap_scalp_strategy import VWAPScalpStrategy


class FakeCandle:
    def __init__(self, symbol, high, low, close, volume, timestamp):
        self.symbol = symbol
        self.high = high
        self.low = low
        self.close = close
        self.volume = volume
        self.timestamp = timestamp


def make_strategy(**overrides):
    params = {
        "rsi_period": 14, "atr_period": 14, "deviation_atr_mult": 1.5,
        "rsi_oversold": 30.0, "rsi_overbought": 70.0, "min_atr_pct": 0.15,
        "target_pct": 1.10, "stop_loss_atr_mult": 1.0,
        **overrides,
    }
    s = VWAPScalpStrategy(strategy_id="VWAP_SCALP_V1", symbol="BTCUSDT", bot_id=41, **params)
    s.config.update({"grid_lower": 0.0, "grid_upper": 1_000_000.0, "investment_amount": 10000.0})
    return s


def _ts(minute: int):
    return datetime(2026, 1, 1, 0, minute, tzinfo=timezone.utc)


async def feed_flat_warmup(s, price=100.0, half_range=0.5, candles=20, symbol="BTCUSDT", volume=10.0, start_minute=0):
    """A quiet, range-bound warm-up: builds real ATR/VWAP history without
    any net RSI move (equal up/down noise nets to a neutral RSI)."""
    for i in range(candles):
        wobble = half_range if i % 2 == 0 else -half_range
        close = price + wobble
        await s.process_candle(FakeCandle(
            symbol, close + half_range, close - half_range, close, volume, _ts(start_minute + i)
        ))
    return start_minute + candles


async def feed_downtrend(s, start=100.0, step=3.0, half_range=0.5, candles=25, symbol="BTCUSDT", volume=10.0, start_minute=0):
    price = start
    signals = []
    for i in range(candles):
        price -= step
        signals = await s.process_candle(FakeCandle(
            symbol, price + half_range, price - half_range, price, volume, _ts(start_minute + i)
        ))
    return signals, price


async def feed_uptrend(s, start=100.0, step=3.0, half_range=0.5, candles=25, symbol="BTCUSDT", volume=10.0, start_minute=0):
    price = start
    signals = []
    for i in range(candles):
        price += step
        signals = await s.process_candle(FakeCandle(
            symbol, price + half_range, price - half_range, price, volume, _ts(start_minute + i)
        ))
    return signals, price


async def test_wrong_symbol_ignored():
    s = make_strategy()
    assert await s.process_candle(FakeCandle("ETHUSDT", 100, 100, 100, 10, _ts(0))) == []


async def test_no_signal_before_enough_history():
    s = make_strategy()
    signals = await s.process_candle(FakeCandle("BTCUSDT", 100.5, 99.5, 100, 10, _ts(0)))
    assert signals == []


async def test_no_signal_during_quiet_range_bound_warmup():
    s = make_strategy()
    next_minute = await feed_flat_warmup(s, candles=20)
    signals = await s.process_candle(FakeCandle("BTCUSDT", 100.5, 99.5, 100, 10, _ts(next_minute)))
    assert signals == []


async def test_sustained_selloff_triggers_buy_with_fee_aware_target_and_atr_stop():
    s = make_strategy()
    next_minute = await feed_flat_warmup(s, candles=20)
    signals, final_price = await feed_downtrend(s, start=100.0, step=3.0, candles=25, start_minute=next_minute)

    assert len(signals) == 1, "a sustained one-directional move away from VWAP with RSI confirmation must trigger an entry"
    sig = signals[0]
    assert sig.side.value == "BUY"
    assert sig.suggested_price == pytest.approx(final_price, abs=1.0)

    # take_profit_price is target_pct GROSS above entry -- not "return to
    # VWAP" the way VWAPReversionStrategy works, since this strategy's
    # whole point is a defined per-trade profit goal.
    expected_tp = sig.suggested_price * (1 + s.target_pct / 100.0)
    assert sig.take_profit_price == pytest.approx(expected_tp, rel=1e-6)
    assert sig.take_profit_price > sig.suggested_price

    # stop_loss_price is an ATR multiple away, not a flat percentage.
    assert sig.stop_loss_price < sig.suggested_price
    assert 0.0 < sig.confidence <= 1.0


async def test_sustained_rally_triggers_sell():
    s = make_strategy()
    next_minute = await feed_flat_warmup(s, candles=20)
    signals, final_price = await feed_uptrend(s, start=100.0, step=3.0, candles=25, start_minute=next_minute)

    assert len(signals) == 1
    sig = signals[0]
    assert sig.side.value == "SELL"
    expected_tp = sig.suggested_price * (1 - s.target_pct / 100.0)
    assert sig.take_profit_price == pytest.approx(expected_tp, rel=1e-6)
    assert sig.take_profit_price < sig.suggested_price
    assert sig.stop_loss_price > sig.suggested_price


async def test_no_entry_while_in_position(monkeypatch):
    s = make_strategy()
    monkeypatch.setattr(s, "is_flat", lambda: False)
    next_minute = await feed_flat_warmup(s, candles=20)
    signals, _ = await feed_downtrend(s, start=100.0, step=3.0, candles=25, start_minute=next_minute)
    assert signals == []


async def test_no_signal_outside_configured_price_range():
    s = make_strategy()
    s.config.update({"grid_lower": 50.0, "grid_upper": 95.0})
    next_minute = await feed_flat_warmup(s, candles=20)
    signals, final_price = await feed_downtrend(s, start=100.0, step=3.0, candles=25, start_minute=next_minute)
    # The sell-off pushes price below the configured floor entirely --
    # blocked by the trade-zone gate regardless of how strong the signal is.
    assert final_price < 50.0
    assert signals == []


async def test_dead_market_below_min_atr_is_never_traded():
    """
    A market too quiet for target_pct to be a realistic move must never
    trigger, even if price technically drifts away from VWAP -- entering
    a fixed-target scalp with no real volatility just ties up capital.
    """
    s = make_strategy(min_atr_pct=5.0)  # unrealistically high floor -- nothing this quiet ever passes
    next_minute = await feed_flat_warmup(s, candles=20, half_range=0.1)
    signals, _ = await feed_downtrend(s, start=100.0, step=0.3, half_range=0.1, candles=25, start_minute=next_minute)
    assert signals == []


async def test_take_profit_target_is_configurable_above_round_trip_fees():
    """Sanity check the fee-awareness rationale actually holds arithmetically:
    the default 1.10% gross target still clears Binance's ~0.08% round-trip
    taker fee, leaving a real (if slim) net profit close to the 1% headline."""
    s = make_strategy()
    entry = 100.0
    gross_target = entry * (1 + s.target_pct / 100.0)
    round_trip_fee_pct = 0.08
    net_pct = (gross_target - entry) / entry * 100.0 - round_trip_fee_pct
    assert net_pct == pytest.approx(1.02, abs=0.05)
