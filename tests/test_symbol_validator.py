import pytest

from market_data.adapters.binance_symbol_validator import is_well_formed_symbol


@pytest.mark.parametrize("symbol,expected", [
    ("BTCUSDT", True),    # 3-char base asset — regression test: an earlier
                           # version required a 5-char minimum prefix and
                           # rejected every major coin (BTC, ETH, SOL, BNB, XRP)
    ("ETHUSDT", True),
    ("SOLUSDT", True),
    ("DOTUSDT", True),
    ("MATICUSDT", True),  # well-formed even though it doesn't exist on testnet
    ("BNBUSDC", True),     # USDC-margined pairs are also valid (top-50 roster)
    ("1000SHIBUSDC", True),
    ("MUSDT", True),       # single-character base (MemeCore) -- real Binance contract
    ("BTCUSD", False),     # USD alone isn't a supported quote asset
    ("A", False),
    ("USDT", False),      # no base asset at all
    ("BTC", False),       # missing USDT suffix
    ("btcusdt", False),   # must be uppercase
    ("BTC USDT", False),
    ("BTC-USDT", False),
    ("garbage!!", False),
    ("", False),
])
def test_symbol_format(symbol, expected):
    assert is_well_formed_symbol(symbol) is expected
