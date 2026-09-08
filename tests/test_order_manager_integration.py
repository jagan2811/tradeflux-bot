"""
End-to-end OMS test against a real Postgres instance: signal -> entry
fill -> position opened -> bracket TP/SL placed -> TP triggers -> position
closed with realized PnL. Skipped automatically if Postgres isn't
reachable (see tests/conftest.py) — run `docker-compose up -d timescaledb`
and `python scripts/bootstrap_db.py` first to exercise this for real.
"""
import asyncio

import pytest
from sqlalchemy import text

from core.models.enums import OrderSide, OrderType
from core.models.events import SignalEvent
from database.repository import TradingRepository
from execution.brokers.paper_broker import PaperBrokerClient
from execution.oms.order_manager import OrderManager
from execution.oms.position_store import PositionStore
from risk.limits import RiskEngine
from risk.risk_manager import RiskManager
from risk.kill_switch import EmergencyKillSwitch


async def _drain(broker: PaperBrokerClient):
    while broker._background_tasks:
        await asyncio.gather(*list(broker._background_tasks))


@pytest.fixture
async def om(db_session):
    # Clean slate for this bot/symbol so the test is repeatable.
    await db_session.execute(text("DELETE FROM order_executions WHERE bot_id = 999"))
    await db_session.execute(text("DELETE FROM positions WHERE bot_id = 999"))
    await db_session.execute(text("""
        INSERT INTO bot_configs (bot_id, stop_loss_pct, take_profit_pct)
        VALUES (999, 5.0, 10.0)
        ON CONFLICT (bot_id) DO UPDATE SET stop_loss_pct = 5.0, take_profit_pct = 10.0
    """))
    await db_session.commit()

    broker = PaperBrokerClient(starting_balance=10000.0)
    broker.mock_prices["BTCUSDT"] = 100.0

    kill_switch = EmergencyKillSwitch(broker)
    risk_manager = RiskManager(
        limits=RiskEngine(max_notional_per_order=5000.0, max_concurrent_positions=4, max_aggregate_notional=20000.0),
        kill_switch=kill_switch,
    )
    position_store = PositionStore()
    mark_prices = {"BTCUSDT": 100.0}

    manager = OrderManager(broker, risk_manager, position_store, mark_prices)
    manager.broker_for_test = broker
    return manager


async def test_entry_fill_opens_position_and_places_brackets(om):
    broker = om.broker
    signal = SignalEvent(
        strategy_id="TEST_STRAT", bot_id=999, symbol="BTCUSDT",
        side=OrderSide.BUY, order_type=OrderType.MARKET,
        suggested_quantity=1.0, suggested_price=100.0,
    )

    await om.submit_entry(signal)
    await _drain(broker)
    await asyncio.sleep(0.1)  # let the entry-fill's async bracket placement finish

    snap = om.position_store.get(999, "BTCUSDT")
    assert snap is not None
    assert snap.size == 1.0
    assert snap.avg_entry_price == 100.0
    assert snap.take_profit_price == pytest.approx(110.0)
    assert snap.stop_loss_price == pytest.approx(95.0)


async def test_signal_supplied_exit_prices_override_config_percentages(om):
    """
    A strategy (e.g. the grid strategy) can dictate its own exact TP/SL
    instead of the bot's stop_loss_pct/take_profit_pct config. This
    exercises the full path — SignalEvent -> order_executions override
    columns -> confirmed fill -> bracket placement — against the real DB,
    not just the in-process unit tests of GridStrategy's own math.
    """
    broker = om.broker
    signal = SignalEvent(
        strategy_id="TEST_STRAT", bot_id=999, symbol="BTCUSDT",
        side=OrderSide.BUY, order_type=OrderType.MARKET,
        suggested_quantity=1.0, suggested_price=100.0,
        take_profit_price=103.0,  # explicit levels, NOT derived from stop_loss_pct=5 / take_profit_pct=10
        stop_loss_price=98.0,
    )

    await om.submit_entry(signal)
    await _drain(broker)
    await asyncio.sleep(0.1)

    snap = om.position_store.get(999, "BTCUSDT")
    assert snap is not None
    assert snap.take_profit_price == pytest.approx(103.0)
    assert snap.stop_loss_price == pytest.approx(98.0)
    assert set(broker.resting_orders.keys()) == {
        f"NXS_EXIT_{snap.id}_SL", f"NXS_EXIT_{snap.id}_TP"
    }


async def test_take_profit_trigger_closes_position(om):
    broker = om.broker
    signal = SignalEvent(
        strategy_id="TEST_STRAT", bot_id=999, symbol="BTCUSDT",
        side=OrderSide.BUY, order_type=OrderType.MARKET,
        suggested_quantity=1.0, suggested_price=100.0,
    )
    await om.submit_entry(signal)
    await _drain(broker)
    await asyncio.sleep(0.1)

    assert not om.position_store.is_flat(999, "BTCUSDT")

    broker.update_mock_price("BTCUSDT", 111.0)  # crosses the 110 take-profit
    await _drain(broker)
    await asyncio.sleep(0.1)

    assert om.position_store.is_flat(999, "BTCUSDT")
    assert broker.resting_orders == {}


async def test_duplicate_signal_within_window_is_suppressed(om, db_session):
    broker = om.broker
    signal = SignalEvent(
        strategy_id="TEST_STRAT", bot_id=999, symbol="BTCUSDT",
        side=OrderSide.BUY, order_type=OrderType.MARKET,
        suggested_quantity=1.0, suggested_price=100.0,
    )
    await om.submit_entry(signal)
    await om.submit_entry(signal)  # identical signal, same idempotency-key window
    await _drain(broker)
    await asyncio.sleep(0.1)

    repo = TradingRepository(db_session)
    orders = await repo.get_recent_orders(limit=50)
    # Only one entry order should have been created despite two submit_entry calls.
    buy_entries = [o for o in orders if o.bot_id == 999 and o.side == OrderSide.BUY and "EXIT" not in o.client_order_id]
    assert len(buy_entries) == 1
