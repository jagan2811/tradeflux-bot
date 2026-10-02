"""
Bots start fail-closed (N5 in SAFETY_AUDIT_2026-10-02_REVISED.md). Strategies
used to be built un-paused with class-default sizing, so until the first status
and settings polls landed a Stopped bot could trade, sized from defaults (Goal
Hunter: a $10,000 investment_amount). Now a strategy is built paused, its
status is read before the market feed connects, and its signals aren't traded
until its own settings have been read.
"""
import pytest
from sqlalchemy import text

from apps.worker.trading_engine import TradingEngine, _load_strategy_config, build_strategy
from core.models.enums import OrderSide
from core.models.events import SignalEvent
from tests.test_signal_queue import engine  # noqa: F401 -- the fixture

_RUNNING, _STOPPED, _NO_ROWS = 995, 994, 993


def _goal_hunter(bot_id):
    return build_strategy({"id": bot_id, "symbol": "BTCUSDT", "strategy_id": "GOAL_HUNTER_V1", "strategy_params": {}})


@pytest.fixture
async def bot_rows(db_session):
    """A Running and a Stopped bot status, and settings for the Running bot only."""
    async def wipe():
        for table in ("bot_status", "bot_configs"):
            await db_session.execute(text(f"DELETE FROM {table} WHERE bot_id IN (:a, :b, :c)"),
                                     {"a": _RUNNING, "b": _STOPPED, "c": _NO_ROWS})
        await db_session.commit()

    await wipe()
    await db_session.execute(text("INSERT INTO bot_status (bot_id, status, updated_at) VALUES "
                                  "(:r, 'Running', NOW()), (:s, 'Stopped', NOW())"), {"r": _RUNNING, "s": _STOPPED})
    await db_session.execute(text("INSERT INTO bot_configs (bot_id, investment_amount, leverage) VALUES (:r, 268, 5)"),
                             {"r": _RUNNING})
    await db_session.commit()
    yield
    await wipe()


def test_a_strategy_is_built_paused_and_unsized():
    strategy = _goal_hunter(_RUNNING)
    assert strategy.is_paused is True and strategy.config_loaded is False


async def test_settings_count_only_when_the_bots_own_row_was_read(bot_rows):
    with_row, without_row = _goal_hunter(_RUNNING), _goal_hunter(_NO_ROWS)
    await _load_strategy_config(with_row)
    await _load_strategy_config(without_row)
    assert with_row.config_loaded is True and with_row.config["investment_amount"] == 268
    assert without_row.config_loaded is False, "class defaults are never traded on"


async def test_status_comes_from_bot_status_and_no_row_stays_paused(bot_rows):
    engine = TradingEngine.__new__(TradingEngine)
    running, stopped, unknown = _goal_hunter(_RUNNING), _goal_hunter(_STOPPED), _goal_hunter(_NO_ROWS)
    engine._bot_map = {s.bot_id: s for s in (running, stopped, unknown)}

    await engine._apply_bot_statuses()

    assert (running.is_paused, stopped.is_paused, unknown.is_paused) == (False, True, True)


async def test_a_signal_from_a_bot_whose_settings_arent_loaded_is_skipped(engine):
    strategy = _goal_hunter(999)
    engine._bot_map[999] = strategy
    signal = SignalEvent(symbol="BTCUSDT", strategy_id="GOAL_HUNTER_V1", bot_id=999, side=OrderSide.BUY,
                         confidence=0.95, suggested_quantity=1.0, suggested_price=100.0)
    from core.time_utils import utcnow

    await engine._process_signal(signal, utcnow())
    assert engine.submitted == [] and engine.recorded == [("skipped", "bot settings not loaded yet")]

    strategy.config_loaded = True
    await engine._process_signal(signal, utcnow())
    assert len(engine.submitted) == 1
