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

    @staticmethod
    def calculate_macd(
        series: pd.Series, fast_period: int = 12, slow_period: int = 26, signal_period: int = 9
    ):
        """
        MACD (Moving Average Convergence/Divergence): the fast EMA minus
        the slow EMA, plus a signal line (an EMA of the MACD line itself)
        and the histogram (MACD minus signal). Returns (macd_line,
        signal_line, histogram) as three pd.Series aligned to the input.
        """
        fast_ema = series.ewm(span=fast_period, adjust=False).mean()
        slow_ema = series.ewm(span=slow_period, adjust=False).mean()
        macd_line = fast_ema - slow_ema
        signal_line = macd_line.ewm(span=signal_period, adjust=False).mean()
        histogram = macd_line - signal_line
        return macd_line, signal_line, histogram

    @staticmethod
    def calculate_adx(high: pd.Series, low: pd.Series, close: pd.Series, period: int = 14):
        """
        ADX (Average Directional Index) plus its directional components,
        via Wilder's smoothing (the standard definition). Returns
        (adx, plus_di, minus_di) as three pd.Series aligned to the input.
        ADX itself measures trend *strength* regardless of direction;
        +DI/-DI carry the direction.
        """
        up_move = high.diff()
        down_move = -low.diff()

        plus_dm = pd.Series(
            np.where((up_move > down_move) & (up_move > 0), up_move, 0.0), index=high.index
        )
        minus_dm = pd.Series(
            np.where((down_move > up_move) & (down_move > 0), down_move, 0.0), index=high.index
        )

        prev_close = close.shift()
        tr = pd.concat(
            [high - low, (high - prev_close).abs(), (low - prev_close).abs()], axis=1
        ).max(axis=1)
        atr = tr.ewm(alpha=1 / period, adjust=False, min_periods=period).mean()

        plus_di = 100 * plus_dm.ewm(alpha=1 / period, adjust=False, min_periods=period).mean() / atr.replace(0, np.nan)
        minus_di = 100 * minus_dm.ewm(alpha=1 / period, adjust=False, min_periods=period).mean() / atr.replace(0, np.nan)

        dx = 100 * (plus_di - minus_di).abs() / (plus_di + minus_di).replace(0, np.nan)
        adx = dx.ewm(alpha=1 / period, adjust=False, min_periods=period).mean()

        return adx.fillna(0.0), plus_di.fillna(0.0), minus_di.fillna(0.0)

    @staticmethod
    def calculate_vwap(high: pd.Series, low: pd.Series, close: pd.Series, volume: pd.Series) -> pd.Series:
        """
        Volume-Weighted Average Price, cumulative over the entire input
        series. VWAP is a session-anchored indicator (it resets at a
        boundary, typically the start of the trading day) rather than a
        rolling one -- callers that want a real session VWAP must feed in
        only the current session's candles and re-seed on rollover (see
        VWAPReversionStrategy, which maintains its own running sums for
        exactly that reason rather than calling this on unbounded history).
        """
        typical_price = (high + low + close) / 3
        cum_pv = (typical_price * volume).cumsum()
        cum_vol = volume.cumsum().replace(0, np.nan)
        return (cum_pv / cum_vol).ffill().fillna(typical_price)