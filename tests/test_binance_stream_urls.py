"""
The WebSocket URLs per account type. Binance retired the real account's
unprefixed URLs on 2026-04-23; they still connect but deliver nothing, so a
wrong URL shows up only as silence.
"""
from core.config.settings import Settings
from market_data.adapters import binance_ws


def _settings(testnet: bool) -> Settings:
    return Settings(_env_file=None, BINANCE_TESTNET=testnet)


def _market_url(monkeypatch, testnet: bool) -> str:
    monkeypatch.setattr(binance_ws, "settings", _settings(testnet))
    return binance_ws.BinanceWebSocketAdapter(symbols=["ADAUSDT"])._build_stream_url()


def test_real_account_prices_use_the_market_url(monkeypatch):
    assert _market_url(monkeypatch, False) == (
        "wss://fstream.binance.com/market/stream?streams=adausdt@ticker/adausdt@kline_1m")


def test_demo_prices_keep_the_unprefixed_url(monkeypatch):
    assert _market_url(monkeypatch, True) == (
        "wss://demo-fstream.binance.com/stream?streams=adausdt@ticker/adausdt@kline_1m")


def test_real_account_order_updates_use_the_private_url():
    assert _settings(False).binance_user_ws_url("key-1") == (
        "wss://fstream.binance.com/private/ws?listenKey=key-1&events=ORDER_TRADE_UPDATE/listenKeyExpired")


def test_demo_order_updates_keep_the_unprefixed_url():
    assert _settings(True).binance_user_ws_url("key-1") == "wss://demo-fstream.binance.com/ws/key-1"
