import time
from core.exceptions import DataQualityError
from core.logging import setup_logger

logger = setup_logger("QualityGuard")

# Minimum plausible exchange timestamp (Jan 1 2020 00:00:00 UTC in ms).
# Any value below this is treated as missing/uninitialised (e.g. default 0).
_MIN_VALID_TS_MS = 1_577_836_800_000


class DataQualityGuard:
    """Validates incoming streaming data to prevent corrupted ticks from reaching the strategy engine."""

    def __init__(self, max_drift_ms: int = 60000):
        self.max_drift_ms = max_drift_ms

    def validate_tick(self, symbol: str, price: float, exchange_ts: int) -> bool:
        """
        Validates a single market tick.
        Raises DataQualityError if the data is structurally invalid or severely delayed.

        If exchange_ts is 0 or pre-2020 (a clear sentinel / uninitialised value),
        the drift check is skipped with a warning rather than raising — the price
        check still runs so genuinely bad ticks are still caught.
        """
        # --- Price sanity check (always enforced) ---
        if price <= 0:
            logger.warning(f"Invalid price {price} detected for {symbol}")
            raise DataQualityError(f"Negative or zero price for {symbol}")

        # --- Timestamp drift check (skipped for obviously invalid timestamps) ---
        if exchange_ts < _MIN_VALID_TS_MS:
            # Log once so the missing field is visible in telemetry,
            # but don't reject the tick — the price itself is valid.
            logger.warning(
                f"[{symbol}] exchange_ts={exchange_ts} looks uninitialised "
                f"(< Jan 2020). Skipping drift check."
            )
            return True

        # time.time() is always a true Unix/UTC timestamp. The previous
        # implementation used datetime.utcnow().timestamp() — that method
        # returns a *naive* datetime whose value is UTC, but .timestamp()
        # on a naive datetime silently assumes it's in *local* time and
        # converts accordingly. On a UTC+5:30 machine that produced a
        # permanent, false ~5.5-hour "drift" on every single tick, for
        # every symbol, rejecting all of them — which meant mark prices
        # never updated from real data and paper fills used stale defaults.
        current_ts = int(time.time() * 1000)
        drift = abs(current_ts - exchange_ts)

        if drift > self.max_drift_ms:
            logger.warning(f"Timestamp drift of {drift}ms detected for {symbol}")
            raise DataQualityError(f"Tick data for {symbol} is too old (Drift: {drift}ms)")

        return True

    def validate_candle(self, symbol: str, open_: float, high: float, low: float, close: float, volume: float) -> bool:
        """
        Sanity-checks a closed candle before it reaches strategies. Previously
        only ticker messages were validated — a malformed kline payload
        (e.g. a zero/negative OHLC value from a corrupted message) would
        flow straight into indicator math unchecked.
        """
        if min(open_, high, low, close) <= 0:
            raise DataQualityError(f"Non-positive OHLC value in candle for {symbol}: O={open_} H={high} L={low} C={close}")
        if volume < 0:
            raise DataQualityError(f"Negative volume in candle for {symbol}: {volume}")
        if high < low:
            raise DataQualityError(f"Candle high < low for {symbol}: H={high} L={low}")
        if not (low <= open_ <= high and low <= close <= high):
            raise DataQualityError(f"Candle open/close outside high/low range for {symbol}: O={open_} H={high} L={low} C={close}")
        return True