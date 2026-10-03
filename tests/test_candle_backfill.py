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

class _Recorder:
    """Stands in for the aggregator and quality guard: accepts anything."""
    async def add_candle(self, candle):
        pass

    def validate_candle(self, *args):
        pass


@pytest.fixture
def engine():
    engine = TradingEngine.__new__(TradingEngine)
    engine._held_candles, engine._backfill_locks, engine._backfill_tasks = {}, {}, set()
    engine._signal_queue = asyncio.Queue()
    engine.aggregator = engine.quality_guard = _Recorder()
    return engine


def _hunter(bot_id, symbol="BTCUSDT"):
    strategy = build_strategy({"id": bot_id, "symbol": symbol, "strategy_id": "GOAL_HUNTER_V1", "strategy_params": {}})
    strategy.is_paused = False                                 # a running bot
    return strategy


def _with_strategies(engine, *strategies):
    engine.active_strategies = list(strategies)
    engine.feature_engine = trading_engine.FeatureEngine(active_strategies=list(strategies))


def _kline_message(minute, symbol="BTCUSDT", close=100.0):
    closed_at = T0 + timedelta(minutes=minute)
    return {"stream": f"{symbol.lower()}@kline_1m", "data": {"k": {
        "s": symbol, "i": "1m", "o": close, "h": close + 1, "l": close - 1, "c": close, "v": 1.0, "x": True,
        "T": int(closed_at.replace(tzinfo=__import__("datetime").timezone.utc).timestamp() * 1000)}}}


async def test_each_strategy_gets_the_candles_newer_than_its_last(engine, monkeypatch):
    fetched = []

    async def klines(symbol, interval, limit, **kwargs):
        fetched.append(symbol)
        return [_candle(m, symbol) for m in range(6)]          # minutes 0..5, closed

    monkeypatch.setattr(trading_engine, "fetch_closed_klines", klines)
    behind, current, fresh = _hunter(1), _hunter(2, "ETHUSDT"), _hunter(3, "SOLUSDT")
    behind.last_candle_ts = T0 + timedelta(minutes=2)          # missed 3, 4, 5
    current.last_candle_ts = T0 + timedelta(minutes=5)         # missed nothing
    fresh.last_candle_ts = None                                # never got a candle: warm-up's job, not this
    _with_strategies(engine, behind, current, fresh)

    await engine._backfill_missed_candles()

    assert list(behind._closes) == [100.0, 100.0, 100.0] and behind.last_candle_ts == T0 + timedelta(minutes=5)
    assert list(current._closes) == [] and current.last_candle_ts == T0 + timedelta(minutes=5)
    assert sorted(fetched) == ["BTCUSDT", "ETHUSDT"]


async def test_a_coin_whose_candles_cant_be_fetched_is_left_as_it_was(engine, monkeypatch):
    async def nothing(symbol, interval, limit, **kwargs):
        return []

    monkeypatch.setattr(trading_engine, "fetch_closed_klines", nothing)
    strategy = _hunter(1)
    strategy.last_candle_ts = T0
    _with_strategies(engine, strategy)
    await engine._backfill_missed_candles()
    assert strategy.last_candle_ts == T0 and list(strategy._closes) == []


async def test_only_the_missed_minutes_are_fetched(engine, monkeypatch):
    limits = {}

    async def klines(symbol, interval, limit, **kwargs):
        limits[symbol] = limit
        return []

    monkeypatch.setattr(trading_engine, "fetch_closed_klines", klines)
    recent, long_gone = _hunter(1), _hunter(2, "ETHUSDT")
    recent.last_candle_ts = trading_engine.utcnow() - timedelta(minutes=3)
    long_gone.last_candle_ts = trading_engine.utcnow() - timedelta(days=2)
    _with_strategies(engine, recent, long_gone)
    await engine._backfill_missed_candles()
    assert limits == {"BTCUSDT": 5, "ETHUSDT": trading_engine._WARMUP_CANDLES}


async def test_the_reconnect_hook_returns_at_once_and_live_candles_wait_their_turn(engine, monkeypatch):
    # 2-3 Oct 2026: the fill-in ran inside the hook for ~100 s, the unread
    # socket missed Binance's pings and dropped, and every reconnect started
    # another -- 11 hours with every price dropped as stale.
    release = asyncio.Event()

    async def slow_klines(symbol, interval, limit, **kwargs):
        await release.wait()
        return [_candle(m, symbol, close=100.0 + m) for m in range(6)]   # minutes 0..5

    monkeypatch.setattr(trading_engine, "fetch_closed_klines", slow_klines)
    strategy = _hunter(1)
    strategy.last_candle_ts = T0 + timedelta(minutes=2)
    _with_strategies(engine, strategy)

    await asyncio.wait_for(engine._on_market_data_reconnected(), timeout=1)

    # Live candles keep arriving while BTCUSDT is being filled in: held, not fed.
    await engine.handle_message(_kline_message(5, close=105.0))     # also in the fill-in
    await engine.handle_message(_kline_message(6, close=106.0))
    assert list(strategy._closes) == [] and len(engine._held_candles["BTCUSDT"]) == 2

    release.set()
    await asyncio.gather(*engine._backfill_tasks)

    # Missed 3, 4, 5 first, then the held 6 -- the held 5 is a duplicate.
    assert list(strategy._closes) == [103.0, 104.0, 105.0, 106.0]
    assert strategy.last_candle_ts == T0 + timedelta(minutes=6)
    assert "BTCUSDT" not in engine._held_candles

    # Afterwards candles go straight to the strategy again.
    await engine.handle_message(_kline_message(7, close=107.0))
    assert list(strategy._closes)[-1] == 107.0


async def test_a_failed_fill_in_still_releases_the_held_candles(engine, monkeypatch):
    async def broken(symbol, interval, limit, **kwargs):
        raise RuntimeError("network down")

    monkeypatch.setattr(trading_engine, "fetch_closed_klines", broken)
    strategy = _hunter(1)
    strategy.last_candle_ts = T0
    _with_strategies(engine, strategy)
    engine._held_candles["BTCUSDT"] = [_candle(1, close=101.0)]
    await engine._backfill_missed_candles()
    assert list(strategy._closes) == [101.0] and "BTCUSDT" not in engine._held_candles
