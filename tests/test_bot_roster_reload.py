"""
The engine used to read the `bots` table only at startup, so bots recreated
from the dashboard showed "Running" while the engine kept evaluating the
deleted ones -- no signals at all. Covers the roster diff, the kline
warm-up parsing, and FeatureEngine's replayed-candle guard.
"""
from datetime import datetime

from apps.worker.trading_engine import bot_signature, build_strategy, plan_roster_changes
from core.models.events import CandleEvent
from features.feature_engine import FeatureEngine
from market_data.adapters.binance_klines import parse_closed_klines
from strategies.grid_strategy import GridStrategy


def _row(id_, symbol="BTCUSDT", strategy_id="GOAL_HUNTER_V1", params=None):
    return {"id": id_, "symbol": symbol, "strategy_id": strategy_id, "strategy_params": params or {"target_roi_pct": 10}}


def test_recreated_bots_replace_the_deleted_ones():
    loaded = {464: bot_signature(_row(464)), 465: bot_signature(_row(465, "ETHUSDT"))}
    to_load, to_drop = plan_roster_changes(loaded, [_row(568), _row(569, "ETHUSDT")])
    assert sorted(to_drop) == [464, 465]
    assert [r["id"] for r in to_load] == [568, 569]


def test_unchanged_roster_is_a_no_op():
    rows = [_row(1), _row(2, "ETHUSDT")]
    loaded = {r["id"]: bot_signature(r) for r in rows}
    assert plan_roster_changes(loaded, rows) == ([], [])


def test_edited_params_rebuild_the_bot():
    loaded = {1: bot_signature(_row(1))}
    to_load, to_drop = plan_roster_changes(loaded, [_row(1, params={"target_roi_pct": 20})])
    assert to_drop == [1] and [r["id"] for r in to_load] == [1]


def test_bot_loaded_without_a_signature_is_rebuilt_once():
    to_load, to_drop = plan_roster_changes({1: None}, [_row(1)])
    assert to_drop == [1] and len(to_load) == 1


def test_built_strategy_carries_its_signature_and_skips_unknown_types():
    strategy = build_strategy(_row(7))
    assert strategy.bot_id == 7 and strategy.roster_signature == bot_signature(_row(7))
    assert build_strategy(_row(8, strategy_id="NOPE")) is None


def test_parse_closed_klines_drops_the_forming_candle():
    rows = [
        [0, "1", "2", "0.5", "1.5", "10", 59_999, "0", 1, "0", "0", "0"],
        [60_000, "1.5", "2.5", "1", "2", "20", 119_999, "0", 1, "0", "0", "0"],
    ]
    candles = parse_closed_klines(rows, "BTCUSDT", "1m", now_ms=100_000)
    assert len(candles) == 1
    c = candles[0]
    assert (c.open, c.high, c.low, c.close, c.volume) == (1.0, 2.0, 0.5, 1.5, 10.0)
    assert c.timestamp == datetime(1970, 1, 1, 0, 0, 59, 999000)


async def test_goal_hunter_warm_up_fills_history_without_signalling():
    strategy = build_strategy(_row(9))
    strategy.is_paused = True                              # warm-up must work for paused bots too
    candles = [_candle_at(i) for i in range(200)]
    await strategy.warm_up(candles)
    assert len(strategy._closes) == strategy._closes.maxlen == 150
    assert strategy._closes[-1] == candles[-1].close
    assert strategy.is_paused is True


def _candle_at(i):
    from datetime import timedelta
    return CandleEvent(symbol="BTCUSDT", interval="1m", open=100 + i, high=101 + i, low=99 + i,
                       close=100.5 + i, volume=1, is_closed=True,
                       timestamp=datetime(2026, 9, 27) + timedelta(minutes=i))


async def test_default_warm_up_replays_process_candle_even_when_paused():
    from strategies.base_strategy import BaseStrategy

    class Replayed(BaseStrategy):
        async def on_tick(self, tick):
            return None

        async def process_candle(self, candle):
            if not self.is_paused:
                self.seen.append(candle.timestamp)
            return []

    s = Replayed("R", "BTCUSDT", 1)
    s.seen, s.is_paused = [], True
    await s.warm_up([_candle_at(0), _candle_at(1)])
    assert len(s.seen) == 2 and s.is_paused is True


def test_grid_strategy_opts_out_of_warmup():
    assert GridStrategy.needs_warmup is False


class _Recorder:
    symbol = "BTCUSDT"
    strategy_id = "REC"

    def __init__(self):
        self.seen = []
        self.last_candle_ts = None

    async def process_candle(self, candle):
        self.seen.append(candle.timestamp)
        return []


def _candle(minute):
    return CandleEvent(symbol="BTCUSDT", interval="1m", open=1, high=1, low=1, close=1,
                       volume=1, is_closed=True, timestamp=datetime(2026, 9, 27, 12, minute, 59))


async def test_feature_engine_skips_candles_already_replayed_by_warmup():
    strategy = _Recorder()
    strategy.last_candle_ts = _candle(5).timestamp        # warm-up ended here
    engine = FeatureEngine([strategy])
    for minute in (5, 6, 6, 7):                           # duplicate 5, WS resend of 6
        await engine.process_candle(_candle(minute))
    assert strategy.seen == [_candle(6).timestamp, _candle(7).timestamp]
