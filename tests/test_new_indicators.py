import pytest
import pandas as pd

from features.indicators import TechnicalIndicators


def test_macd_is_zero_on_a_flat_series():
    series = pd.Series([100.0] * 40)
    macd_line, signal_line, hist = TechnicalIndicators.calculate_macd(series)
    assert macd_line.iloc[-1] == pytest.approx(0.0, abs=1e-9)
    assert signal_line.iloc[-1] == pytest.approx(0.0, abs=1e-9)
    assert hist.iloc[-1] == pytest.approx(0.0, abs=1e-9)


def test_macd_is_positive_during_a_sustained_uptrend():
    series = pd.Series([100.0 + i for i in range(40)])
    macd_line, _, _ = TechnicalIndicators.calculate_macd(series)
    assert macd_line.iloc[-1] > 0


def test_adx_plus_di_dominant_in_a_clean_uptrend():
    closes = pd.Series([100.0 + i for i in range(40)])
    highs = closes + 0.5
    lows = closes - 0.5
    adx, plus_di, minus_di = TechnicalIndicators.calculate_adx(highs, lows, closes, period=5)
    assert plus_di.iloc[-1] > minus_di.iloc[-1]
    assert adx.iloc[-1] > 0


def test_adx_minus_di_dominant_in_a_clean_downtrend():
    closes = pd.Series([140.0 - i for i in range(40)])
    highs = closes + 0.5
    lows = closes - 0.5
    _, plus_di, minus_di = TechnicalIndicators.calculate_adx(highs, lows, closes, period=5)
    assert minus_di.iloc[-1] > plus_di.iloc[-1]


def test_vwap_equals_typical_price_on_a_single_bar():
    high = pd.Series([101.0])
    low = pd.Series([99.0])
    close = pd.Series([100.0])
    volume = pd.Series([10.0])
    vwap = TechnicalIndicators.calculate_vwap(high, low, close, volume)
    assert vwap.iloc[0] == pytest.approx(100.0)


def test_vwap_weights_toward_the_higher_volume_bar():
    high = pd.Series([100.0, 100.0])
    low = pd.Series([100.0, 100.0])
    close = pd.Series([100.0, 200.0])
    volume = pd.Series([90.0, 10.0])
    vwap = TechnicalIndicators.calculate_vwap(high, low, close, volume)
    # 90% of the volume traded at 100 -- the cumulative VWAP should sit
    # much closer to 100 than to the naive 150 midpoint.
    assert vwap.iloc[-1] < 120.0
