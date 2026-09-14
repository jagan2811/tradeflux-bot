import pytest
from datetime import datetime, timedelta, timezone

from strategies.vwap_bounce_strategy import VWAPBounceStrategy

_BASE_TS = datetime(2026, 1, 1, 0, 0, tzinfo=timezone.utc)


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
        "timeframe_minutes": 5, "rsi_period": 14, "proximity_pct": 0.3,
        "rsi_oversold": 35.0, "rsi_overbought": 65.0,
        "min_target_pct": 0.5, "max_target_pct": 1.0, "sl_beyond_wick_pct": 0.5,
        **overrides,
    }
    s = VWAPBounceStrategy(strategy_id="VWAP_BOUNCE_V1", symbol="BTCUSDT", bot_id=42, **params)
    s.config.update({"grid_lower": 0.0, "grid_upper": 1_000_000.0, "investment_amount": 10000.0})
    return s


def _ts(minute: int):
    return _BASE_TS + timedelta(minutes=minute)


async def feed_bars(s, bars, symbol="BTCUSDT"):
    """
    Feeds one 1-minute candle per synthetic bar, each timestamped into its
    own timeframe_minutes-sized bucket, so every candle IS the whole bar
    (no averaging needed across multiple 1m ticks per bucket -- that path
    is covered separately by test_only_evaluates_on_bar_close).

    bars[i]'s signals are returned only once bars[i+1] arrives (that's
    what actually finalizes bar i) -- the LAST bar in the list is left
    in-progress, so include one extra trailing bar after whatever bar you
    want evaluated.
    """
    last_signals = []
    for i, (high, low, close, volume) in enumerate(bars):
        last_signals = await s.process_candle(
            FakeCandle(symbol, high, low, close, volume, _ts(i * s.timeframe_minutes))
        )
    return last_signals


def _tiny_decline_bars(start=100.0, step=0.02, count=26, half_range=0.01, volume=10.0):
    """
    A monotonic decline small enough that VWAP (the cumulative average of
    every bar's typical price so far) stays within proximity_pct of the
    current price, while still being a pure downtrend -- RSI cares about
    the DIRECTION of every move, not its size, so even a tiny step drives
    Wilder's RSI toward 0 once enough periods have accumulated (avg_gain
    stays exactly 0 throughout, since every delta is negative).
    """
    bars = []
    price = start
    for _ in range(count):
        bars.append((price + half_range, price - half_range, price, volume))
        price -= step
    return bars


def _tiny_rally_bars(start=100.0, step=0.02, count=26, half_range=0.01, volume=10.0):
    bars = []
    price = start
    for _ in range(count):
        bars.append((price + half_range, price - half_range, price, volume))
        price += step
    return bars


async def test_wrong_symbol_ignored():
    s = make_strategy()
    assert await s.process_candle(FakeCandle("ETHUSDT", 100, 100, 100, 10, _ts(0))) == []


async def test_no_signal_before_enough_bars_closed():
    s = make_strategy()
    signals = await feed_bars(s, _tiny_decline_bars(count=5))
    assert signals == []


async def test_sustained_tiny_selloff_near_vwap_triggers_buy():
    s = make_strategy()
    signals = await feed_bars(s, _tiny_decline_bars())

    assert len(signals) == 1, "a sustained decline landing close to VWAP with oversold RSI must trigger an entry"
    sig = signals[0]
    assert sig.side.value == "BUY"

    # take_profit_price targets the VWAP retest but clamped to at least
    # min_target_pct -- the raw VWAP-close gap here is tiny (well under
    # 0.5%), so the clamp must be what actually set the target.
    expected_tp = sig.suggested_price * (1 + s.min_target_pct / 100.0)
    assert sig.take_profit_price == pytest.approx(expected_tp, rel=1e-6)

    # stop_loss_price is beyond the triggering bar's LOW, not a distance
    # from the entry/close price.
    assert sig.stop_loss_price < sig.suggested_price
    assert 0.0 < sig.confidence <= 1.0


async def test_sustained_tiny_rally_near_vwap_triggers_sell():
    s = make_strategy()
    signals = await feed_bars(s, _tiny_rally_bars())

    assert len(signals) == 1
    sig = signals[0]
    assert sig.side.value == "SELL"
    expected_tp = sig.suggested_price * (1 - s.min_target_pct / 100.0)
    assert sig.take_profit_price == pytest.approx(expected_tp, rel=1e-6)
    assert sig.stop_loss_price > sig.suggested_price


async def test_take_profit_is_capped_when_vwap_is_farther_than_max_target():
    """A steep decline whose VWAP sits farther than max_target_pct away
    must cap the target there instead of waiting for the full retest."""
    s = make_strategy(proximity_pct=20.0, max_target_pct=0.5)  # widen the entry gate so the far VWAP still qualifies
    bars = _tiny_decline_bars(step=0.5, count=26, half_range=0.05)
    signals = await feed_bars(s, bars)

    assert len(signals) == 1
    sig = signals[0]
    expected_tp = sig.suggested_price * (1 + s.max_target_pct / 100.0)
    assert sig.take_profit_price == pytest.approx(expected_tp, rel=1e-6)


async def test_no_entry_when_price_has_moved_too_far_from_vwap():
    """Even with a clearly oversold RSI, a price that has drifted more
    than proximity_pct away from VWAP is "far from the level", not "sitting
    at it" -- this strategy's whole thesis is a bounce AT VWAP, so it must
    not fire."""
    s = make_strategy(proximity_pct=0.05)  # unrealistically tight -- the normal decline below will exceed it
    signals = await feed_bars(s, _tiny_decline_bars(step=0.05, count=26))
    assert signals == []


async def test_no_signal_while_price_sits_flat_at_vwap():
    s = make_strategy()
    flat_bars = [(100.1, 99.9, 100.0, 10.0)] * 20
    signals = await feed_bars(s, flat_bars)
    assert signals == []


async def test_no_entry_while_in_position(monkeypatch):
    s = make_strategy()
    monkeypatch.setattr(s, "is_flat", lambda: False)
    signals = await feed_bars(s, _tiny_decline_bars())
    assert signals == []


async def test_no_signal_outside_configured_price_range():
    s = make_strategy()
    s.config.update({"grid_lower": 50.0, "grid_upper": 99.99})
    bars = _tiny_decline_bars(step=0.5, count=26)  # ends well below 99.99
    signals = await feed_bars(s, bars)
    assert signals == []


async def test_only_evaluates_on_bar_close_not_every_1m_tick():
    """
    Core of the timeframe-aggregation fix: feeding several 1-minute ticks
    WITHIN the same timeframe_minutes bucket must never itself produce a
    signal -- only the tick that starts a NEW bucket (finalizing the
    previous one) may.
    """
    s = make_strategy(timeframe_minutes=5)
    # Warm up with enough distinct closed bars first.
    await feed_bars(s, _tiny_decline_bars(count=20))

    # feed_bars leaves its LAST candle's bar still in progress -- flush it
    # by opening a new bucket, so the assertions below start from a clean,
    # freshly-opened bucket rather than accidentally finalizing warmup
    # leftovers on their first iteration.
    flush_minute = 20 * s.timeframe_minutes
    await s.process_candle(FakeCandle("BTCUSDT", 95.11, 95.09, 95.10, 10.0, _ts(flush_minute)))

    # Now feed several MORE 1-minute ticks all within that SAME 5-minute
    # bucket -- none of these may produce a signal, since the bar they
    # belong to hasn't closed yet.
    for m in range(flush_minute + 1, flush_minute + 5):
        signals = await s.process_candle(FakeCandle("BTCUSDT", 95.11, 95.09, 95.10, 10.0, _ts(m)))
        assert signals == [], "an in-progress bar must never itself be evaluated"


async def test_confidence_is_bounded():
    s = make_strategy()
    signals = await feed_bars(s, _tiny_decline_bars())
    assert len(signals) == 1
    assert 0.0 < signals[0].confidence <= 1.0
