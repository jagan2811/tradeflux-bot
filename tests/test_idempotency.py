from core.models.enums import OrderSide
from execution.oms.idempotency import IdempotencyKeyGenerator


def test_same_window_produces_same_key():
    key1 = IdempotencyKeyGenerator.generate_client_order_id("EMA_CROSS_V1", "BTCUSDT", OrderSide.BUY, timestamp_ms=1_700_000_000_000)
    key2 = IdempotencyKeyGenerator.generate_client_order_id("EMA_CROSS_V1", "BTCUSDT", OrderSide.BUY, timestamp_ms=1_700_000_000_500)
    assert key1 == key2  # same 1000ms bucket


def test_different_window_produces_different_key():
    key1 = IdempotencyKeyGenerator.generate_client_order_id("EMA_CROSS_V1", "BTCUSDT", OrderSide.BUY, timestamp_ms=1_700_000_000_000)
    key2 = IdempotencyKeyGenerator.generate_client_order_id("EMA_CROSS_V1", "BTCUSDT", OrderSide.BUY, timestamp_ms=1_700_000_001_500)
    assert key1 != key2


def test_different_side_produces_different_key():
    key1 = IdempotencyKeyGenerator.generate_client_order_id("EMA_CROSS_V1", "BTCUSDT", OrderSide.BUY, timestamp_ms=1_700_000_000_000)
    key2 = IdempotencyKeyGenerator.generate_client_order_id("EMA_CROSS_V1", "BTCUSDT", OrderSide.SELL, timestamp_ms=1_700_000_000_000)
    assert key1 != key2


def test_key_length_within_binance_limit():
    key = IdempotencyKeyGenerator.generate_client_order_id("EMA_CROSS_V1", "BTCUSDT", OrderSide.BUY)
    assert len(key) <= 36


def test_exit_order_id_is_deterministic_and_unique_per_position():
    tp1 = IdempotencyKeyGenerator.generate_exit_order_id(42, "TP")
    tp2 = IdempotencyKeyGenerator.generate_exit_order_id(42, "TP")
    sl = IdempotencyKeyGenerator.generate_exit_order_id(42, "SL")
    other_position = IdempotencyKeyGenerator.generate_exit_order_id(43, "TP")

    assert tp1 == tp2
    assert tp1 != sl
    assert tp1 != other_position
    assert len(tp1) <= 36
