import time

import pytest

from core.exceptions import DataQualityError
from market_data.ingestion.quality_guard import DataQualityGuard


def test_current_real_timestamp_is_accepted():
    """
    Regression test for a bug where the drift check used
    datetime.utcnow().timestamp() — which silently mis-converts a naive
    UTC-valued datetime as if it were local time, producing a permanent
    false "drift" equal to the machine's UTC offset (5.5h on a UTC+5:30
    machine) and rejecting every real tick, on every symbol, always.
    A genuinely fresh timestamp (time.time()) must be accepted regardless
    of the machine's local timezone.
    """
    guard = DataQualityGuard(max_drift_ms=60000)
    now_ms = int(time.time() * 1000)
    assert guard.validate_tick("BTCUSDT", 65000.0, now_ms) is True


def test_genuinely_stale_timestamp_is_rejected():
    now_ms = int(time.time() * 1000)
    stale_ms = now_ms - (10 * 60 * 1000)  # 10 minutes old
    with pytest.raises(DataQualityError):
        DataQualityGuard(max_drift_ms=60000).validate_tick("BTCUSDT", 65000.0, stale_ms)


def test_negative_or_zero_price_rejected():
    now_ms = int(time.time() * 1000)
    with pytest.raises(DataQualityError):
        DataQualityGuard().validate_tick("BTCUSDT", 0.0, now_ms)


def test_uninitialised_sentinel_timestamp_skips_drift_check():
    assert DataQualityGuard().validate_tick("BTCUSDT", 65000.0, 0) is True


def test_valid_candle_passes():
    guard = DataQualityGuard()
    assert guard.validate_candle("BTCUSDT", open_=100, high=110, low=95, close=105, volume=10) is True


def test_candle_with_high_below_low_rejected():
    with pytest.raises(DataQualityError):
        DataQualityGuard().validate_candle("BTCUSDT", open_=100, high=90, low=95, close=92, volume=10)
