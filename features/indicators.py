import pandas as pd
import numpy as np


class TechnicalIndicators:
    """Utility class for computing quantitative technical indicators using pandas."""

    @staticmethod
    def calculate_ema(series: pd.Series, period: int) -> pd.Series:
        """Calculates the Exponential Moving Average (EMA)."""
        return series.ewm(span=period, adjust=False).mean()

    @staticmethod
    def calculate_rsi(series: pd.Series, period: int = 14) -> pd.Series:
        """
        Calculates the Relative Strength Index (RSI).

        Uses Wilder's smoothing (ewm with alpha=1/period), which is the
        standard definition — a plain rolling mean understates the RSI
        and reacts differently to the same price action.

        Division-by-zero is handled explicitly:
          - loss == 0 and gain  > 0 → RSI 100 (pure uptrend)
          - gain == 0 and loss  > 0 → RSI 0   (pure downtrend)
          - both zero (flat)        → RSI 50  (neutral)
        """
        delta = series.diff()

        gain = delta.clip(lower=0)
        loss = (-delta).clip(lower=0)

        # Wilder's smoothing: alpha = 1 / period
        avg_gain = gain.ewm(alpha=1 / period, adjust=False, min_periods=period).mean()
        avg_loss = loss.ewm(alpha=1 / period, adjust=False, min_periods=period).mean()

        rs = avg_gain / avg_loss.replace(0, np.nan)
        rsi = 100 - (100 / (1 + rs))

        # Explicit edge cases where avg_loss is zero
        rsi = rsi.where(~((avg_loss == 0) & (avg_gain > 0)), 100.0)
        rsi = rsi.where(~((avg_loss == 0) & (avg_gain == 0)), 50.0)

        return rsi.fillna(50.0)  # Neutral RSI until enough history exists

    @staticmethod
    def calculate_atr(
        high: pd.Series, low: pd.Series, close: pd.Series, period: int = 14
    ) -> pd.Series:
        """
        Calculates the Average True Range (ATR) for volatility measurement.
        Uses Wilder's smoothing to match the standard ATR definition.
        """
        prev_close = close.shift()

        tr1 = high - low
        tr2 = (high - prev_close).abs()
        tr3 = (low - prev_close).abs()

        tr = pd.concat([tr1, tr2, tr3], axis=1).max(axis=1)

        # Wilder's smoothing rather than a simple rolling mean
        return tr.ewm(alpha=1 / period, adjust=False, min_periods=period).mean()

    @staticmethod
    def calculate_sma(series: pd.Series, period: int) -> pd.Series:
        """Simple Moving Average — kept separate so EMA is never confused with SMA."""
        return series.rolling(window=period).mean()

    @staticmethod
    def calculate_bollinger_bands(series: pd.Series, period: int = 20, num_std: float = 2.0):
        """
        Bollinger Bands: an SMA envelope widened/narrowed by rolling
        standard deviation, so the bands themselves adapt to how volatile
        the symbol currently is (unlike a fixed-percentage band). Returns
        (middle, upper, lower) as three pd.Series aligned to the input.
        """
        middle = series.rolling(window=period).mean()
        std = series.rolling(window=period).std()
        upper = middle + num_std * std
        lower = middle - num_std * std
        return middle, upper, lower