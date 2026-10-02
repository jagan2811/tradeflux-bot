"""
Candles missed while the market-data socket reconnects are filled in (#19 in
SAFETY_AUDIT_2026-10-02_REVISED.md). Binance doesn't replay a stream, so the
candles that closed during the gap were never delivered and every strategy's
indicators ran on history with a hole in it.
"""
import asyncio
import json
from datetime import datetime, timedelta

import pytest
import websockets

import apps.worker.trading_engine as trading_engine
from apps.worker.trading_engine import TradingEngine, build_strategy
from core.models.events import CandleEvent
from market_data.adapters.binance_ws import BinanceWebSocketAdapter

T0 = datetime(2026, 10, 2, 12, 0, 59, 999000)


def _candle(minute, symbol="BTCUSDT", close=100.0):
    return CandleEvent(symbol=symbol, interval="1m", open=close, high=close + 1, low=close - 1, close=close,
                       volume=1.0, is_closed=True, timestamp=T0 + timedelta(minutes=minute))


# --- The socket fills in before reading, after a reconnect only ------------------------------

class _ScriptedWS:
    def __init__(self, messages, on_closed):
        self.messages, self.on_closed = list(messages), on_closed

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def recv(self):
        if self.messages:
            return json.dumps(self.messages.pop(0))
        self.on_closed()
        raise websockets.exceptions.ConnectionClosed(None, None)


async def test_a_reconnect_fills_in_before_any_message_is_read(monkeypatch):
    adapter = BinanceWebSocketAdapter(symbols=["BTCUSDT"])
    events = []

    async def backfill():
        events.append("backfill")

    async def on_message(msg):
        events.append(msg["n"])

    adapter.on_reconnected = backfill
    sockets = []

    def connect(url, **kwargs):
        stop = (lambda: setattr(adapter, "is_running", False)) if sockets else (lambda: None)
        sockets.append(1)
        return _ScriptedWS([{"n": f"msg{len(sockets)}"}], on_closed=stop)

    real_sleep = asyncio.sleep

    async def no_wait(_seconds):
        await real_sleep(0)

    monkeypatch.setattr(websockets, "connect", connect)
    monkeypatch.setattr(asyncio, "sleep", no_wait)
    await adapter.connect(on_message)

    assert events == ["msg1", "backfill", "msg2"], "not on the first connect; before reading on a reconnect"


# --- The engine feeds each strategy only what it missed ----------------------------------------

@pytest.fixture
def engine():
    engine = TradingEngine.__new__(TradingEngine)
    return engine


def _hunter(bot_id, symbol="BTCUSDT"):
    strategy = build_strategy({"id": bot_id, "symbol": symbol, "strategy_id": "GOAL_HUNTER_V1", "strategy_params": {}})
    return strategy


async def test_each_strategy_gets_the_candles_newer_than_its_last(engine, monkeypatch):
    fetched = []

    async def klines(symbol, interval, limit):
        fetched.append(symbol)
        return [_candle(m, symbol) for m in range(6)]          # minutes 0..5, closed

    monkeypatch.setattr(trading_engine, "fetch_closed_klines", klines)
    behind, current, fresh = _hunter(1), _hunter(2, "ETHUSDT"), _hunter(3, "SOLUSDT")
    behind.last_candle_ts = T0 + timedelta(minutes=2)          # missed 3, 4, 5
    current.last_candle_ts = T0 + timedelta(minutes=5)         # missed nothing
    fresh.last_candle_ts = None                                # never got a candle: warm-up's job, not this
    engine.active_strategies = [behind, current, fresh]

    await engine._backfill_missed_candles()

    assert list(behind._closes) == [100.0, 100.0, 100.0] and behind.last_candle_ts == T0 + timedelta(minutes=5)
    assert list(current._closes) == [] and current.last_candle_ts == T0 + timedelta(minutes=5)
    assert sorted(fetched) == ["BTCUSDT", "ETHUSDT"]


async def test_a_coin_whose_candles_cant_be_fetched_is_left_as_it_was(engine, monkeypatch):
    async def nothing(symbol, interval, limit):
        return []

    monkeypatch.setattr(trading_engine, "fetch_closed_klines", nothing)
    strategy = _hunter(1)
    strategy.last_candle_ts = T0
    engine.active_strategies = [strategy]
    await engine._backfill_missed_candles()
    assert strategy.last_candle_ts == T0 and list(strategy._closes) == []
