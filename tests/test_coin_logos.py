from scripts.fetch_coin_logos import base_asset


def test_base_asset_strips_the_quote_and_contract_multiplier():
    assert base_asset("BTCUSDT") == "BTC"
    assert base_asset("TIAUSDC") == "TIA"
    assert base_asset("1000PEPEUSDC") == "PEPE"
    assert base_asset("1000SHIBUSDC") == "SHIB"
    assert base_asset("1000000MOGUSDT") == "MOG"
    assert base_asset("MUSDT") == "M"          # one-letter base assets exist
    assert base_asset("FDUSDUSDT") == "FDUSD"  # a quote-named base keeps its name
    assert base_asset("1INCHUSDT") == "1INCH"  # a digit that isn't a multiplier stays
