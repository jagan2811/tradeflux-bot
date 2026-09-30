"""
Batch 14 (M5 in the 2026-09-29 audit): the market-data handler only queues
signals -- a slow order can't hold up ticks and candles for every coin -- and
a signal whose candle closed more than STALE_SIGNAL_SECONDS ago is dropped,
with the reason recorded, instead of traded at a stale price.
"""
import asyncio
import time
from datetime import timedelta

import pytest

from apps.worker.trading_engine import TradingEngine
from core.config.settings import settings
from core.models.enums import OrderSide
from core.models.events import SignalEvent
from core.time_utils import utcnow, to_epoch_ms
from execution.oms.order_manager import EntryOutcome


def _signal(confidence=0.9):
    return SignalEvent(symbol="BTCUSDT", strategy_id="TEST_STRAT", bot_id=999, side=OrderSide.BUY,
                       confidence=confidence, suggested_quantity=1.0, suggested_price=100.0)


@pytest.fixture
def engine(monkeypatch):
    engine = TradingEngine(symbols=[], active_strategies=[])
    engine.is_running = True
    engine.recorded, engine.submitted = [], []

    def record(signal, decision, skip_reason=None, client_order_id=None):
        engine.recorded.append((decision, skip_reason))

    async def submit(signal):
        engine.submitted.append(signal)
        await asyncio.sleep(engine.submit_delay)
        return EntryOutcome(client_order_id="NXS_TEST")

    async def quiet(*args, **kwargs):
        pass

    engine.submit_delay = 0.0
    monkeypatch.setattr(engine.signal_recorder, "record", record)
    monkeypatch.setattr(engine.order_manager, "submit_entry", submit)
    monkeypatch.setattr(engine, "_notify_signal", quiet)
    monkeypatch.setattr(engine.aggregator, "add_candle", quiet)
    yield engine
    engine.is_running = False


async def test_a_signal_from_a_stale_candle_is_dropped_with_the_reason(engine):
    closed = utcnow() - timedelta(seconds=settings.STALE_SIGNAL_SECONDS + 10)

    await engine._process_signal(_signal(), closed)

    assert engine.submitted == []
    [(decision, reason)] = engine.recorded
    assert decision == "skipped" and reason.startswith("stale: its candle closed")


async def test_a_fresh_confident_signal_is_traded(engine):
    await engine._process_signal(_signal(), utcnow() - timedelta(seconds=1))

    assert len(engine.submitted) == 1
    assert engine.recorded == [("submitted", None)]


async def test_a_slow_order_does_not_hold_up_market_data(engine, monkeypatch):
    engine.submit_delay = 2.0                                    # a slow broker call

    async def one_signal(candle):
        return [_signal()]

    monkeypatch.setattr(engine.feature_engine, "process_candle", one_signal)
    kline = {"stream": "btcusdt@kline_1m", "data": {"k": {
        "x": True, "s": "BTCUSDT", "i": "1m", "o": "100", "h": "101", "l": "99", "c": "100", "v": "5",
        "T": to_epoch_ms(utcnow()),
    }}}
    worker = asyncio.create_task(engine._signal_worker())

    started = time.monotonic()
    await engine.handle_message(kline)
    assert time.monotonic() - started < 0.5, "the handler must only queue the signal"

    for _ in range(40):                                          # the worker picks it up
        if engine.submitted:
            break
        await asyncio.sleep(0.05)
    assert len(engine.submitted) == 1

    engine.is_running = False
    worker.cancel()
