"""
End-to-end OMS test against a real Postgres instance: signal -> entry
fill -> position opened -> bracket TP/SL placed -> TP triggers -> position
closed with realized PnL. Skipped automatically if Postgres isn't
reachable (see tests/conftest.py) — run `docker-compose up -d timescaledb`
and `python scripts/bootstrap_db.py` first to exercise this for real.
"""
import asyncio
from datetime import timedelta

import pytest
from sqlalchemy import text

from core.exceptions import ExecutionError, OrderRejectedError, OrderWouldTriggerImmediatelyError, ReduceOnlyRejectedError
from core.models.enums import OrderSide, OrderType, OrderStatus, ExitReason, PositionSide, PositionStatus
from core.models.events import SignalEvent, ExecutionReportEvent
from core.time_utils import utcnow, to_epoch_ms
from database.repository import TradingRepository
from database.models.position import Position
from execution.brokers.paper_broker import PaperBrokerClient
from execution.oms.order_manager import OrderManager
from execution.oms.position_store import PositionStore, PositionSnapshot
from risk.limits import RiskEngine
from risk.risk_manager import RiskManager
from risk.kill_switch import EmergencyKillSwitch


async def _drain(broker: PaperBrokerClient):
    """
    Awaits every in-flight scheduled fill/cancel task to completion.

    The trailing asyncio.sleep(0) matters: awaiting an ALREADY-DONE
    task/future resolves synchronously in this asyncio implementation
    without yielding control back to the event loop, so a task's own
    add_done_callback cleanup (task.add_done_callback(set.discard), which
    is scheduled via loop.call_soon() when the task completes) may not
    have run yet by the time gather() returns -- without a real yield
    here, the `while` condition can keep observing the same
    already-finished-but-not-yet-discarded task forever, spinning at full
    CPU with no progress. Confirmed empirically: removing this sleep(0)
    reproduces an infinite busy-loop once cancel_order's execution-report
    emission became a deferred create_task() (see paper_broker.py).
    """
    while broker._background_tasks:
        await asyncio.gather(*list(broker._background_tasks))
        await asyncio.sleep(0)


@pytest.fixture
async def om(db_session, monkeypatch):
    # resolve_stale_orders() sweeps every non-terminal order in the
    # database. Tests now run against their own database (see conftest.py),
    # but other tests' leftover rows would still be reconciled against this
    # test's paper broker, which knows none of them -- so the sweep stays
    # scoped to this suite's bot_id=999 rows. (Back when tests shared the
    # live database, the unscoped sweep flagged two real take-profits.)
    real_needing = TradingRepository.get_orders_needing_reconciliation

    async def scoped_needing(self, *args, **kwargs):
        return [o for o in await real_needing(self, *args, **kwargs) if o.bot_id == 999]

    monkeypatch.setattr(TradingRepository, "get_orders_needing_reconciliation", scoped_needing)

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
        # Percentages deliberately huge: these tests exercise OMS/order
        # lifecycle behavior, not risk-limit enforcement (see
        # test_risk_limits.py for that) -- and equity_baseline now comes
        # from a real query against this shared, live-trading DB (see
        # OrderManager._get_daily_equity_baseline), so a tight percentage
        # here would make these tests flaky against whatever the real
        # account's equity happens to be at test time.
        # The daily loss limit is effectively off for the same reason (the
        # test database's baseline is whatever an earlier test left);
        # tests/test_daily_loss_limit.py sets its own.
        limits=RiskEngine(max_notional_per_order_pct=1e6, max_concurrent_positions=4, max_aggregate_notional_pct=1e6,
                          max_daily_drawdown_pct=1e6),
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


async def test_entry_and_bracket_orders_populate_leg_and_oco_group_id(om, db_session):
    """
    S-2 groundwork (ORDER_LIFECYCLE_AUDIT.md): the entry order and both
    bracket legs must persist real leg/oco_group_id columns, not leave
    future code to regex-parse client_order_id for this -- purely
    additive metadata, doesn't change any matching behavior.
    """
    broker = om.broker
    signal = SignalEvent(
        strategy_id="TEST_STRAT", bot_id=999, symbol="BTCUSDT",
        side=OrderSide.BUY, order_type=OrderType.MARKET,
        suggested_quantity=1.0, suggested_price=100.0,
    )
    await om.submit_entry(signal)
    await _drain(broker)
    await asyncio.sleep(0.1)

    repo = TradingRepository(db_session)
    orders = await repo.get_recent_orders(limit=50)
    by_id = {o.client_order_id: o for o in orders if o.bot_id == 999}

    entry_order = next(o for o in by_id.values() if o.position_id is not None and "EXIT" not in o.client_order_id)
    assert entry_order.leg == "ENTRY"
    assert entry_order.oco_group_id is None

    sl_order = next(o for o in by_id.values() if o.client_order_id.endswith("_SL"))
    tp_order = next(o for o in by_id.values() if o.client_order_id.endswith("_TP"))
    assert sl_order.leg == "SL"
    assert tp_order.leg == "TP"
    assert sl_order.oco_group_id == f"pos-{entry_order.position_id}"
    assert tp_order.oco_group_id == sl_order.oco_group_id


async def test_recompute_exits_after_fill_reanchors_brackets_to_real_entry_on_slippage(om):
    """
    Regression for a confirmed live incident: GoalHunterStrategy computed
    a take-profit as +2% of its SIGNAL price, but the real MARKET entry
    filled far higher (simulated here as signal=90, real fill=100) --
    without re-anchoring, the "take-profit" (91.8) would land BELOW the
    real entry (100), be immediately in-the-money for the exit side, and
    fire instantly for a loss. recompute_exits_after_fill=True must
    instead preserve the SAME 2% move applied to the real entry (102.0),
    landing safely above it.
    """
    broker = om.broker
    broker.mock_prices["BTCUSDT"] = 100.0  # the REAL price the market entry will fill at

    signal = SignalEvent(
        strategy_id="TEST_STRAT", bot_id=999, symbol="BTCUSDT",
        side=OrderSide.BUY, order_type=OrderType.MARKET,
        suggested_quantity=1.0, suggested_price=90.0,  # the STALE signal price
        take_profit_price=90.0 * 1.02,   # +2% of the stale signal price
        stop_loss_price=90.0 * 0.98,     # -2% of the stale signal price
        recompute_exits_after_fill=True,
    )
    await om.submit_entry(signal)
    await _drain(broker)
    await asyncio.sleep(0.1)

    snap = om.position_store.get(999, "BTCUSDT")
    assert snap is not None
    assert snap.avg_entry_price == pytest.approx(100.0)
    # Re-anchored: the SAME 2% move, applied to the REAL entry (100), not
    # the stale signal price (90) -- both must land on the correct side
    # of the real entry.
    assert snap.take_profit_price == pytest.approx(102.0)
    assert snap.stop_loss_price == pytest.approx(98.0)
    assert snap.take_profit_price > snap.avg_entry_price
    assert snap.stop_loss_price < snap.avg_entry_price


async def test_without_recompute_flag_overrides_are_used_verbatim_even_with_slippage(om):
    """
    Every OTHER strategy using override_tp/sl (e.g. GridStrategy's "next
    grid line up") leaves recompute_exits_after_fill at its default
    (False) because their targets are deliberately absolute market
    levels, not a percentage-of-signal-price move -- those must NOT be
    re-anchored just because the fill slipped. This is the exact
    pre-existing behavior this fix must not disturb.
    """
    broker = om.broker
    broker.mock_prices["BTCUSDT"] = 100.0

    signal = SignalEvent(
        strategy_id="TEST_STRAT", bot_id=999, symbol="BTCUSDT",
        side=OrderSide.BUY, order_type=OrderType.MARKET,
        suggested_quantity=1.0, suggested_price=90.0,
        take_profit_price=91.8,
        stop_loss_price=88.2,
        # recompute_exits_after_fill left at its default (False).
    )
    await om.submit_entry(signal)
    await _drain(broker)
    await asyncio.sleep(0.1)

    snap = om.position_store.get(999, "BTCUSDT")
    assert snap is not None
    assert snap.avg_entry_price == pytest.approx(100.0)
    # Used verbatim -- even though this now sits below the real entry,
    # exactly matching today's behavior for GridStrategy and friends.
    assert snap.take_profit_price == pytest.approx(91.8)
    assert snap.stop_loss_price == pytest.approx(88.2)


async def test_entry_fill_skips_stop_loss_leg_when_disabled(om, db_session):
    """Create Bot's "Stop loss" toggle, off: only the TP leg gets placed,
    and the position's stop_loss_price stays None rather than a computed
    percentage-based level."""
    await db_session.execute(text("UPDATE bot_configs SET stop_loss_enabled = false WHERE bot_id = 999"))
    await db_session.commit()

    broker = om.broker
    signal = SignalEvent(
        strategy_id="TEST_STRAT", bot_id=999, symbol="BTCUSDT",
        side=OrderSide.BUY, order_type=OrderType.MARKET,
        suggested_quantity=1.0, suggested_price=100.0,
    )

    await om.submit_entry(signal)
    await _drain(broker)
    await asyncio.sleep(0.1)

    snap = om.position_store.get(999, "BTCUSDT")
    assert snap is not None
    assert snap.take_profit_price == pytest.approx(110.0)
    assert snap.stop_loss_price is None

    assert not any(o["order_type"] == OrderType.STOP_MARKET.value for o in broker.resting_orders.values()), \
        "no stop-loss order should have been placed for a bot with stop_loss_enabled=False"
    assert any(o["order_type"] == OrderType.TAKE_PROFIT_MARKET.value for o in broker.resting_orders.values())


async def test_submit_entry_syncs_leverage_to_broker_before_first_trade_of_the_day(om):
    """
    Regression: Binance never reports a symbol's real leverage via
    positionRisk/account until set_leverage() has been called for it at
    least once -- previously the only thing that ever called it was the
    dashboard's Bot Settings save, so any bot that opened its first
    position before someone happened to open and save its settings
    screen traded at whatever leverage Binance defaulted to, silently
    mismatched from bot_configs. Confirmed live: two bots (DOGEUSDC,
    HYPEUSDT) traded for hours at the wrong leverage this way.
    submit_entry must push leverage itself, once per bot per day
    (matching _get_bot_leverage's cache cadence), before ever placing an
    entry order -- not rely on someone visiting Bot Settings first.
    """
    broker = om.broker
    calls = []
    real_set_leverage = broker.set_leverage

    async def recording_set_leverage(symbol, leverage):
        calls.append((symbol, leverage))
        return await real_set_leverage(symbol, leverage)

    broker.set_leverage = recording_set_leverage

    signal = SignalEvent(
        strategy_id="TEST_STRAT", bot_id=999, symbol="BTCUSDT",
        side=OrderSide.BUY, order_type=OrderType.MARKET,
        suggested_quantity=1.0, suggested_price=100.0,
    )
    await om.submit_entry(signal)
    await _drain(broker)
    await asyncio.sleep(0.1)

    assert calls == [("BTCUSDT", 5)]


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


async def test_partial_fill_on_exit_order_reduces_position_without_closing_it(om, db_session):
    """
    Regression: a PARTIALLY_FILLED execution report for an exit order
    (e.g. one fill of a resting LIMIT close) used to be silently no-op'd
    -- the DB kept reporting the position at its full original size until
    the resting remainder eventually fully filled or reconciliation's
    grace period caught the broker-vs-ledger drift. Each partial fill
    must reduce the position's size and book its own incremental PnL
    immediately (using Binance's own last-fill quantity/price, "l"/"L"),
    and the final FILLED event must book only its OWN remaining slice,
    not double-count what earlier partials already booked.
    """
    broker = om.broker
    signal = SignalEvent(
        strategy_id="TEST_STRAT", bot_id=999, symbol="BTCUSDT",
        side=OrderSide.BUY, order_type=OrderType.MARKET,
        suggested_quantity=1.0, suggested_price=100.0,
    )
    await om.submit_entry(signal)
    await _drain(broker)
    await asyncio.sleep(0.1)

    snap = om.position_store.get(999, "BTCUSDT")
    assert snap is not None
    position_id = snap.id

    await om.close_position(position_id, limit_price=110.0)
    await _drain(broker)

    repo = TradingRepository(db_session)
    orders = await repo.get_recent_orders(limit=50)
    limit_order = next(o for o in orders if o.position_id == position_id and o.order_type == OrderType.LIMIT)
    client_order_id = limit_order.client_order_id

    # First partial fill: 0.4 of 1.0 @ 105.
    await om.on_execution_report(ExecutionReportEvent(
        order_id="1", client_order_id=client_order_id, symbol="BTCUSDT",
        side=OrderSide.SELL, status=OrderStatus.PARTIALLY_FILLED,
        filled_quantity=0.4, average_price=105.0,
        last_filled_quantity=0.4, last_filled_price=105.0,
        commission_paid=0.01,
    ))
    db_session.expire_all()

    position = await db_session.get(Position, position_id)
    assert position.status == PositionStatus.OPEN
    assert position.size == pytest.approx(0.6)
    assert position.realized_pnl == pytest.approx((105.0 - 100.0) * 0.4 - 0.01)

    snap = om.position_store.get(999, "BTCUSDT")
    assert snap is not None
    assert snap.size == pytest.approx(0.6)

    # Second partial fill: another 0.3 (cumulative 0.7) @ a different price
    # -- must book only the NEW 0.3, not double-count the first 0.4.
    await om.on_execution_report(ExecutionReportEvent(
        order_id="1", client_order_id=client_order_id, symbol="BTCUSDT",
        side=OrderSide.SELL, status=OrderStatus.PARTIALLY_FILLED,
        filled_quantity=0.7, average_price=105.71,
        last_filled_quantity=0.3, last_filled_price=107.0,
        commission_paid=0.01,
    ))
    db_session.expire_all()

    position = await db_session.get(Position, position_id)
    assert position.status == PositionStatus.OPEN
    assert position.size == pytest.approx(0.3)
    expected_pnl_so_far = (105.0 - 100.0) * 0.4 - 0.01 + (107.0 - 100.0) * 0.3 - 0.01
    assert position.realized_pnl == pytest.approx(expected_pnl_so_far)

    # Final fill: the remaining 0.3 (cumulative 1.0) -- must close the
    # position and book only this last increment, not the full 1.0.
    await om.on_execution_report(ExecutionReportEvent(
        order_id="1", client_order_id=client_order_id, symbol="BTCUSDT",
        side=OrderSide.SELL, status=OrderStatus.FILLED,
        filled_quantity=1.0, average_price=105.9,
        last_filled_quantity=0.3, last_filled_price=104.0,
        commission_paid=0.01,
    ))
    db_session.expire_all()

    position = await db_session.get(Position, position_id)
    assert position.status == PositionStatus.CLOSED
    expected_total_pnl = expected_pnl_so_far + (104.0 - 100.0) * 0.3 - 0.01
    assert position.realized_pnl == pytest.approx(expected_total_pnl)
    assert om.position_store.get(999, "BTCUSDT") is None


async def test_partial_fill_falls_back_to_cumulative_delta_without_last_fill_fields(om, db_session):
    """
    A source that can't supply Binance's own last-fill quantity/price
    (the paper broker, or a reconciliation event built from a plain
    get_order() status query) must still book the correct incremental
    amount, computed as the delta against the order's previously-recorded
    cumulative filled_quantity -- not the full cumulative amount, which
    would double-count on a later fill of the same order.
    """
    broker = om.broker
    signal = SignalEvent(
        strategy_id="TEST_STRAT", bot_id=999, symbol="BTCUSDT",
        side=OrderSide.BUY, order_type=OrderType.MARKET,
        suggested_quantity=1.0, suggested_price=100.0,
    )
    await om.submit_entry(signal)
    await _drain(broker)
    await asyncio.sleep(0.1)

    snap = om.position_store.get(999, "BTCUSDT")
    position_id = snap.id

    await om.close_position(position_id, limit_price=110.0)
    await _drain(broker)

    repo = TradingRepository(db_session)
    orders = await repo.get_recent_orders(limit=50)
    limit_order = next(o for o in orders if o.position_id == position_id and o.order_type == OrderType.LIMIT)
    client_order_id = limit_order.client_order_id

    # No last_filled_quantity/_price -- must fall back to
    # filled_quantity(0.5) - previous_filled_quantity(0.0) = 0.5.
    await om.on_execution_report(ExecutionReportEvent(
        order_id="1", client_order_id=client_order_id, symbol="BTCUSDT",
        side=OrderSide.SELL, status=OrderStatus.PARTIALLY_FILLED,
        filled_quantity=0.5, average_price=108.0,
    ))
    db_session.expire_all()
    position = await db_session.get(Position, position_id)
    assert position.size == pytest.approx(0.5)
    assert position.realized_pnl == pytest.approx((108.0 - 100.0) * 0.5)

    # Cumulative filled_quantity advances to 1.0 -- the incremental slice
    # must be 1.0 - 0.5 = 0.5, not the full 1.0.
    await om.on_execution_report(ExecutionReportEvent(
        order_id="1", client_order_id=client_order_id, symbol="BTCUSDT",
        side=OrderSide.SELL, status=OrderStatus.FILLED,
        filled_quantity=1.0, average_price=109.0,
    ))
    db_session.expire_all()
    position = await db_session.get(Position, position_id)
    assert position.status == PositionStatus.CLOSED
    expected_total_pnl = (108.0 - 100.0) * 0.5 + (109.0 - 100.0) * 0.5
    assert position.realized_pnl == pytest.approx(expected_total_pnl)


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


async def test_repeat_execution_report_backfills_commission(om, db_session):
    """
    Regression: a synchronous broker ack (_place_and_track) can mark an
    order FILLED before commission is known -- Binance's place-order
    response doesn't carry it. The real commission arrives later via a
    second execution report reporting the SAME terminal status. Previously
    that repeat was treated as a pure no-op and the commission was
    silently discarded (confirmed live: multiple real orders sat at
    commission_paid=0.0 all session as a result).
    """
    repo = TradingRepository(db_session)
    await repo.create_pending_order({
        "client_order_id": "TEST_COMMISSION_BACKFILL",
        "bot_id": 999,
        "strategy_id": "TEST_STRAT",
        "symbol": "BTCUSDT",
        "side": OrderSide.BUY,
        "order_type": OrderType.MARKET,
        "status": OrderStatus.PENDING_NEW,
        "price": 100.0,
        "quantity": 1.0,
    })

    # First report: the synchronous ack path -- FILLED, no commission info yet.
    await om.on_execution_report(ExecutionReportEvent(
        order_id="1", client_order_id="TEST_COMMISSION_BACKFILL", symbol="BTCUSDT",
        side=OrderSide.BUY, status=OrderStatus.FILLED,
        filled_quantity=1.0, average_price=100.0,
    ))
    db_session.expire_all()  # on_execution_report writes via its own session; drop this session's stale identity-map cache
    order = await repo.get_order_by_client_id("TEST_COMMISSION_BACKFILL")
    assert order.status == OrderStatus.FILLED
    assert order.commission_paid == 0.0

    # Second report: the real WS confirmation, same terminal status, now
    # carries the real commission -- must be backfilled, not discarded.
    await om.on_execution_report(ExecutionReportEvent(
        order_id="1", client_order_id="TEST_COMMISSION_BACKFILL", symbol="BTCUSDT",
        side=OrderSide.BUY, status=OrderStatus.FILLED,
        filled_quantity=1.0, average_price=100.0,
        commission_paid=0.0621, commission_asset="USDT",
    ))
    db_session.expire_all()  # on_execution_report writes via its own session; drop this session's stale identity-map cache
    order = await repo.get_order_by_client_id("TEST_COMMISSION_BACKFILL")
    assert order.commission_paid == pytest.approx(0.0621)
    assert order.commission_asset == "USDT"

    # A third, identical repeat must NOT double-add the commission again.
    await om.on_execution_report(ExecutionReportEvent(
        order_id="1", client_order_id="TEST_COMMISSION_BACKFILL", symbol="BTCUSDT",
        side=OrderSide.BUY, status=OrderStatus.FILLED,
        filled_quantity=1.0, average_price=100.0,
        commission_paid=0.0621, commission_asset="USDT",
    ))
    db_session.expire_all()  # on_execution_report writes via its own session; drop this session's stale identity-map cache
    order = await repo.get_order_by_client_id("TEST_COMMISSION_BACKFILL")
    assert order.commission_paid == pytest.approx(0.0621)


async def test_close_position_with_limit_price_places_resting_limit_order(om, db_session):
    """
    "Limit Close Position": close_position(position_id, limit_price=...)
    should place a reduce-only LIMIT order at that price instead of an
    immediate MARKET order, and it should rest (not fill) until price
    actually reaches it.
    """
    broker = om.broker
    signal = SignalEvent(
        strategy_id="TEST_STRAT", bot_id=999, symbol="BTCUSDT",
        side=OrderSide.BUY, order_type=OrderType.MARKET,
        suggested_quantity=1.0, suggested_price=100.0,
    )
    await om.submit_entry(signal)
    await _drain(broker)
    await asyncio.sleep(0.1)

    snap = om.position_store.get(999, "BTCUSDT")
    assert snap is not None

    await om.close_position(snap.id, limit_price=110.0)
    await _drain(broker)

    # Position is still open -- a resting limit order hasn't filled yet.
    assert om.position_store.get(999, "BTCUSDT") is not None

    repo = TradingRepository(db_session)
    orders = await repo.get_recent_orders(limit=50)
    # The entry fill's own SL/TP brackets also have "EXIT" client_order_ids
    # (and stay in the DB as CANCELED rows once _flatten_position cancels
    # them) -- filter to the LIMIT order specifically.
    limit_exit_orders = [o for o in orders if o.position_id == snap.id and o.order_type == OrderType.LIMIT]
    assert len(limit_exit_orders) == 1
    assert limit_exit_orders[0].price == pytest.approx(110.0)

    # Now move price to the limit -- it should fill and close the position.
    broker.update_mock_price("BTCUSDT", 110.0)
    await _drain(broker)
    await asyncio.sleep(0.1)
    assert om.position_store.get(999, "BTCUSDT") is None


async def test_limit_close_cancels_original_tp_sl_brackets_and_edit_never_duplicates(om, db_session):
    """
    Regression/scenario check: a user reported that after using "Edit
    price" to re-price a resting Limit Close, Binance's own UI showed the
    re-priced order as a *second*, separate resting order alongside the
    position's original Take Profit/Stop Loss brackets -- i.e. a "basic"
    LIMIT order coexisting with the still-live "conditional" TP bracket,
    instead of the TP/SL being retired the moment a manual close was
    requested.

    This proves the OMS's actual behavior end-to-end: requesting a Limit
    Close cancels BOTH original brackets (not just their sibling on a
    fill) immediately, and editing the price afterward replaces the one
    manual order in place -- it never resurrects or duplicates anything,
    and at every point in the sequence there is exactly ONE live order
    for this position.
    """
    broker = om.broker
    signal = SignalEvent(
        strategy_id="TEST_STRAT", bot_id=999, symbol="BTCUSDT",
        side=OrderSide.BUY, order_type=OrderType.MARKET,
        suggested_quantity=1.0, suggested_price=100.0,
    )
    await om.submit_entry(signal)
    await _drain(broker)
    await asyncio.sleep(0.1)

    snap = om.position_store.get(999, "BTCUSDT")
    assert snap is not None
    assert snap.take_profit_price == pytest.approx(110.0)
    assert snap.stop_loss_price == pytest.approx(95.0)

    async def live_orders_for_position():
        # expire_all() first: the OMS commits every state change through
        # its own short-lived AsyncSessionLocal() sessions (by design --
        # see order_manager.py), never this fixture's db_session. Without
        # expiring, a second read through the SAME session on
        # already-identity-mapped rows would silently return their
        # stale, first-read attribute values instead of re-querying --
        # not a real "the row didn't change" result.
        db_session.expire_all()
        repo = TradingRepository(db_session)
        orders = await repo.get_recent_orders(limit=50)
        return [
            o for o in orders
            if o.position_id == snap.id and o.status in (OrderStatus.NEW, OrderStatus.PENDING_NEW, OrderStatus.PARTIALLY_FILLED)
        ]

    # Right after entry: exactly the two brackets, nothing else.
    live = await live_orders_for_position()
    assert {o.order_type for o in live} == {OrderType.STOP_MARKET, OrderType.TAKE_PROFIT_MARKET}

    # Request a Limit Close -- both original brackets must be retired
    # immediately, leaving exactly the one manual LIMIT order.
    await om.close_position(snap.id, limit_price=110.0)
    await _drain(broker)
    assert om.position_store.get(999, "BTCUSDT") is not None  # resting, not yet filled

    live = await live_orders_for_position()
    assert len(live) == 1
    assert live[0].order_type == OrderType.LIMIT
    assert live[0].price == pytest.approx(110.0)

    db_session.expire_all()
    repo = TradingRepository(db_session)
    all_orders = await repo.get_recent_orders(limit=50)
    brackets = [o for o in all_orders if o.position_id == snap.id and o.order_type in (OrderType.STOP_MARKET, OrderType.TAKE_PROFIT_MARKET)]
    assert len(brackets) == 2
    assert all(o.status == OrderStatus.CANCELED for o in brackets)

    # "Edit price" -- re-request the close at a new price. This must
    # REPLACE the one live order, never add a second one, and must NOT
    # resurrect either retired bracket.
    await om.close_position(snap.id, limit_price=115.0)
    await _drain(broker)

    live = await live_orders_for_position()
    assert len(live) == 1
    assert live[0].order_type == OrderType.LIMIT
    assert live[0].price == pytest.approx(115.0)

    db_session.expire_all()
    all_orders = await repo.get_recent_orders(limit=50)
    brackets = [o for o in all_orders if o.position_id == snap.id and o.order_type in (OrderType.STOP_MARKET, OrderType.TAKE_PROFIT_MARKET)]
    assert all(o.status == OrderStatus.CANCELED for o in brackets), "editing the close price must never bring a bracket back"

    # And it actually closes at the new (not the old) price.
    broker.update_mock_price("BTCUSDT", 115.0)
    await _drain(broker)
    await asyncio.sleep(0.1)
    assert om.position_store.get(999, "BTCUSDT") is None


async def test_close_position_reprice_cancels_stale_order_and_places_new_one(om, db_session):
    """
    Regression: re-requesting a Limit Close at a DIFFERENT price than an
    already-resting one for the same position used to be silently
    ignored -- the idempotency check found *an* order already existed for
    the leg and returned early regardless of price, so the resting order
    on the exchange never updated even though the dashboard showed the
    new requested price. Confirmed live: changing a limit close price in
    the dashboard left the real Binance order resting at the stale price
    indefinitely. A re-price must cancel the stale order and place a
    fresh one at the new price.
    """
    broker = om.broker
    signal = SignalEvent(
        strategy_id="TEST_STRAT", bot_id=999, symbol="BTCUSDT",
        side=OrderSide.BUY, order_type=OrderType.MARKET,
        suggested_quantity=1.0, suggested_price=100.0,
    )
    await om.submit_entry(signal)
    await _drain(broker)
    await asyncio.sleep(0.1)

    snap = om.position_store.get(999, "BTCUSDT")
    assert snap is not None

    await om.close_position(snap.id, limit_price=110.0)
    await _drain(broker)
    assert om.position_store.get(999, "BTCUSDT") is not None

    # Re-price to 115.0 -- the 110.0 order must be cancelled, not left resting.
    await om.close_position(snap.id, limit_price=115.0)
    await _drain(broker)
    assert om.position_store.get(999, "BTCUSDT") is not None

    repo = TradingRepository(db_session)
    orders = await repo.get_recent_orders(limit=50)
    limit_exit_orders = [o for o in orders if o.position_id == snap.id and o.order_type == OrderType.LIMIT]
    assert len(limit_exit_orders) == 2
    by_price = {round(o.price, 4): o.status for o in limit_exit_orders}
    assert by_price[110.0] == OrderStatus.CANCELED
    assert by_price[115.0] == OrderStatus.NEW

    # The old 110.0 price no longer triggers a fill; only the new 115.0 does.
    broker.update_mock_price("BTCUSDT", 110.0)
    await _drain(broker)
    await asyncio.sleep(0.1)
    assert om.position_store.get(999, "BTCUSDT") is not None

    broker.update_mock_price("BTCUSDT", 115.0)
    await _drain(broker)
    await asyncio.sleep(0.1)
    assert om.position_store.get(999, "BTCUSDT") is None


async def test_update_take_profit_cancels_old_bracket_and_places_new_one(om, db_session):
    """
    "Edit Take Profit": update_take_profit(position_id, new_price) should
    cancel the resting TAKE_PROFIT_MARKET order placed at entry and
    replace it with a new one at new_price, on the real broker (paper
    here, real Binance in live mode) -- not just in the DB. The sibling
    stop-loss order must be left completely untouched.
    """
    broker = om.broker
    signal = SignalEvent(
        strategy_id="TEST_STRAT", bot_id=999, symbol="BTCUSDT",
        side=OrderSide.BUY, order_type=OrderType.MARKET,
        suggested_quantity=1.0, suggested_price=100.0,
    )
    await om.submit_entry(signal)
    await _drain(broker)
    await asyncio.sleep(0.1)

    snap = om.position_store.get(999, "BTCUSDT")
    assert snap is not None
    original_tp = snap.take_profit_price  # 100 * 1.10 = 110.0 from bot_configs
    assert original_tp == pytest.approx(110.0)

    await om.update_take_profit(snap.id, 120.0)
    await _drain(broker)

    # The PositionStore snapshot (what strategies/dashboard-adjacent code
    # reads) reflects the new price immediately, not just the DB row.
    assert om.position_store.get(999, "BTCUSDT").take_profit_price == pytest.approx(120.0)

    repo = TradingRepository(db_session)
    orders = await repo.get_recent_orders(limit=50)
    tp_orders = [o for o in orders if o.position_id == snap.id and o.order_type == OrderType.TAKE_PROFIT_MARKET]
    sl_orders = [o for o in orders if o.position_id == snap.id and o.order_type == OrderType.STOP_MARKET]

    assert len(tp_orders) == 2
    by_price = {round(o.price, 4): o.status for o in tp_orders}
    assert by_price[110.0] == OrderStatus.CANCELED
    assert by_price[120.0] == OrderStatus.NEW

    # The stop-loss bracket is a completely separate leg -- untouched.
    assert len(sl_orders) == 1
    assert sl_orders[0].status == OrderStatus.NEW
    assert sl_orders[0].price == pytest.approx(95.0)  # 100 * (1 - 0.05) from bot_configs

    # The DB position row itself is updated too, and the pending flag
    # (had it been set by the API layer) would be cleared.
    result = await db_session.execute(text("SELECT take_profit_price, pending_take_profit_price FROM positions WHERE id = :id"), {"id": snap.id})
    row = result.mappings().fetchone()
    assert row["take_profit_price"] == pytest.approx(120.0)
    assert row["pending_take_profit_price"] is None

    # The old 110.0 trigger no longer closes the position; only the new
    # 120.0 one does -- proving this is a real, functioning broker order,
    # not just a DB bookkeeping change.
    broker.update_mock_price("BTCUSDT", 110.0)
    await _drain(broker)
    await asyncio.sleep(0.1)
    assert om.position_store.get(999, "BTCUSDT") is not None

    broker.update_mock_price("BTCUSDT", 120.0)
    await _drain(broker)
    await asyncio.sleep(0.1)
    assert om.position_store.get(999, "BTCUSDT") is None


async def test_update_take_profit_is_a_no_op_when_price_is_unchanged(om, db_session):
    broker = om.broker
    signal = SignalEvent(
        strategy_id="TEST_STRAT", bot_id=999, symbol="BTCUSDT",
        side=OrderSide.BUY, order_type=OrderType.MARKET,
        suggested_quantity=1.0, suggested_price=100.0,
    )
    await om.submit_entry(signal)
    await _drain(broker)
    await asyncio.sleep(0.1)

    snap = om.position_store.get(999, "BTCUSDT")
    assert snap is not None

    # Re-requesting the SAME price the bracket already rests at should
    # cancel/replace nothing.
    await om.update_take_profit(snap.id, snap.take_profit_price)
    await _drain(broker)

    repo = TradingRepository(db_session)
    orders = await repo.get_recent_orders(limit=50)
    tp_orders = [o for o in orders if o.position_id == snap.id and o.order_type == OrderType.TAKE_PROFIT_MARKET]
    assert len(tp_orders) == 1
    assert tp_orders[0].status == OrderStatus.NEW


async def test_update_take_profit_on_closed_position_is_a_safe_no_op(om):
    """A stale/bogus position id (already closed, or never existed) must
    not raise -- it should just be a warned-and-ignored no-op, the same
    defensive shape close_position() already uses."""
    await om.update_take_profit(999999, 123.45)


async def test_update_stop_loss_cancels_old_bracket_and_places_new_one(om, db_session):
    """
    "Edit Stop Loss": update_stop_loss(position_id, new_price) should
    cancel the resting STOP_MARKET order placed at entry and replace it
    with a new one at new_price, on the real broker (paper here, real
    Binance in live mode) -- not just in the DB. The sibling take-profit
    order must be left completely untouched. Mirrors
    test_update_take_profit_cancels_old_bracket_and_places_new_one, since
    both share OrderManager._update_exit_bracket.
    """
    broker = om.broker
    signal = SignalEvent(
        strategy_id="TEST_STRAT", bot_id=999, symbol="BTCUSDT",
        side=OrderSide.BUY, order_type=OrderType.MARKET,
        suggested_quantity=1.0, suggested_price=100.0,
    )
    await om.submit_entry(signal)
    await _drain(broker)
    await asyncio.sleep(0.1)

    snap = om.position_store.get(999, "BTCUSDT")
    assert snap is not None
    original_sl = snap.stop_loss_price  # 100 * 0.95 = 95.0 from bot_configs
    assert original_sl == pytest.approx(95.0)

    await om.update_stop_loss(snap.id, 90.0)
    await _drain(broker)

    # The PositionStore snapshot (what strategies/dashboard-adjacent code
    # reads) reflects the new price immediately, not just the DB row.
    assert om.position_store.get(999, "BTCUSDT").stop_loss_price == pytest.approx(90.0)

    repo = TradingRepository(db_session)
    orders = await repo.get_recent_orders(limit=50)
    sl_orders = [o for o in orders if o.position_id == snap.id and o.order_type == OrderType.STOP_MARKET]
    tp_orders = [o for o in orders if o.position_id == snap.id and o.order_type == OrderType.TAKE_PROFIT_MARKET]

    assert len(sl_orders) == 2
    by_price = {round(o.price, 4): o.status for o in sl_orders}
    assert by_price[95.0] == OrderStatus.CANCELED
    assert by_price[90.0] == OrderStatus.NEW

    # The take-profit bracket is a completely separate leg -- untouched.
    assert len(tp_orders) == 1
    assert tp_orders[0].status == OrderStatus.NEW
    assert tp_orders[0].price == pytest.approx(110.0)  # 100 * (1 + 0.10) from bot_configs

    # The DB position row itself is updated too, and the pending flag
    # (had it been set by the API layer) would be cleared.
    result = await db_session.execute(text("SELECT stop_loss_price, pending_stop_loss_price FROM positions WHERE id = :id"), {"id": snap.id})
    row = result.mappings().fetchone()
    assert row["stop_loss_price"] == pytest.approx(90.0)
    assert row["pending_stop_loss_price"] is None

    # The old 95.0 trigger no longer closes the position; only the new
    # 90.0 one does -- proving this is a real, functioning broker order,
    # not just a DB bookkeeping change.
    broker.update_mock_price("BTCUSDT", 95.0)
    await _drain(broker)
    await asyncio.sleep(0.1)
    assert om.position_store.get(999, "BTCUSDT") is not None

    broker.update_mock_price("BTCUSDT", 90.0)
    await _drain(broker)
    await asyncio.sleep(0.1)
    assert om.position_store.get(999, "BTCUSDT") is None


async def test_update_stop_loss_is_a_no_op_when_price_is_unchanged(om, db_session):
    broker = om.broker
    signal = SignalEvent(
        strategy_id="TEST_STRAT", bot_id=999, symbol="BTCUSDT",
        side=OrderSide.BUY, order_type=OrderType.MARKET,
        suggested_quantity=1.0, suggested_price=100.0,
    )
    await om.submit_entry(signal)
    await _drain(broker)
    await asyncio.sleep(0.1)

    snap = om.position_store.get(999, "BTCUSDT")
    assert snap is not None

    # Re-requesting the SAME price the bracket already rests at should
    # cancel/replace nothing.
    await om.update_stop_loss(snap.id, snap.stop_loss_price)
    await _drain(broker)

    repo = TradingRepository(db_session)
    orders = await repo.get_recent_orders(limit=50)
    sl_orders = [o for o in orders if o.position_id == snap.id and o.order_type == OrderType.STOP_MARKET]
    assert len(sl_orders) == 1
    assert sl_orders[0].status == OrderStatus.NEW


async def test_update_stop_loss_on_closed_position_is_a_safe_no_op(om):
    """A stale/bogus position id (already closed, or never existed) must
    not raise -- it should just be a warned-and-ignored no-op, the same
    defensive shape close_position() already uses."""
    await om.update_stop_loss(999999, 123.45)


async def test_close_position_reprice_does_not_churn_when_cancel_fails(om, db_session):
    """
    Regression: if the cancel of a stale-priced resting order never
    succeeds (e.g. Binance -2011 "Unknown order sent" for reasons outside
    our control) so its DB status never advances past NEW, repeated polls
    of the SAME still-open close request used to re-detect "price
    mismatch" against that same permanently-NEW row every single time --
    the id-resolution walk only ever advanced past DEAD (terminal)
    entries, so it kept landing back on that live-but-stale base row
    instead of the replacement already placed for it. Each poll placed
    ANOTHER real replacement order on the exchange, and the bracket-
    cleanup step then cancelled the PREVIOUS poll's replacement (mistaking
    it for an unrelated bracket, since only the base id was excluded),
    churning a brand new order onto the exchange every ~5s forever.
    Confirmed live: 15 LIMIT orders placed and cancelled for one position
    in under two minutes. Repeated polls at the same new price must place
    exactly ONE replacement and then stabilize.
    """
    broker = om.broker
    signal = SignalEvent(
        strategy_id="TEST_STRAT", bot_id=999, symbol="BTCUSDT",
        side=OrderSide.BUY, order_type=OrderType.MARKET,
        suggested_quantity=1.0, suggested_price=100.0,
    )
    await om.submit_entry(signal)
    await _drain(broker)
    await asyncio.sleep(0.1)

    snap = om.position_store.get(999, "BTCUSDT")
    assert snap is not None

    await om.close_position(snap.id, limit_price=110.0)
    await _drain(broker)
    assert om.position_store.get(999, "BTCUSDT") is not None

    # Simulate cancel_order always failing (e.g. Binance -2011) so the
    # stale order's DB status never advances past NEW.
    original_cancel = broker.cancel_order

    async def _always_fail_cancel(*args, **kwargs):
        raise Exception("simulated: -2011 Unknown order sent")
    broker.cancel_order = _always_fail_cancel

    # Re-price to 115.0, repeatedly -- simulating several 5s polls of the
    # same still-open close request against the same stale base order.
    for _ in range(4):
        await om.close_position(snap.id, limit_price=115.0)
        await _drain(broker)
        await asyncio.sleep(0.05)

    broker.cancel_order = original_cancel

    repo = TradingRepository(db_session)
    orders = await repo.get_recent_orders(limit=50)
    limit_115_orders = [
        o for o in orders
        if o.position_id == snap.id and o.order_type == OrderType.LIMIT and o.price == pytest.approx(115.0)
    ]
    # Exactly one replacement order should exist at the new price, not
    # one per repeated poll.
    assert len(limit_115_orders) == 1
    assert limit_115_orders[0].status == OrderStatus.NEW


async def test_reduce_only_rejection_auto_closes_a_position_the_broker_confirms_flat(om, db_session):
    """
    Regression: a stale position (its real close missed by this process --
    a dropped WS fill event, a manual action on the exchange, or a testnet
    account reset) used to retry the identical close order forever once
    Binance started rejecting it with -2022 "ReduceOnly Order is
    rejected" -- confirmed live, 20 attempts over 26+ minutes against a
    position Binance reported as flat (0) the entire time. A ReduceOnly
    rejection, confirmed against the broker's real (flat) position, must
    auto-close the stale local position instead.
    """
    broker = om.broker
    signal = SignalEvent(
        strategy_id="TEST_STRAT", bot_id=999, symbol="BTCUSDT",
        side=OrderSide.BUY, order_type=OrderType.MARKET,
        suggested_quantity=1.0, suggested_price=100.0,
    )
    await om.submit_entry(signal)
    await _drain(broker)
    await asyncio.sleep(0.1)

    snap = om.position_store.get(999, "BTCUSDT")
    assert snap is not None

    # Simulate Binance: no position at all for this symbol (already
    # closed/reset outside our tracking), and every close attempt gets
    # rejected as ReduceOnly since there's nothing to reduce.
    async def _no_positions():
        return []
    broker.get_positions = _no_positions

    async def _reject_reduce_only(*args, **kwargs):
        raise ReduceOnlyRejectedError('API HTTP Error: {"code":-2022,"msg":"ReduceOnly Order is rejected."}')
    broker.place_order = _reject_reduce_only

    await om.close_position(snap.id, reason=ExitReason.MANUAL)
    await _drain(broker)

    # The position is gone from the live cache immediately -- not left
    # stuck for a future poll to retry.
    assert om.position_store.get(999, "BTCUSDT") is None

    result = await db_session.execute(text("SELECT status, close_requested FROM positions WHERE id = :id"), {"id": snap.id})
    row = result.mappings().fetchone()
    assert row["status"] == "CLOSED"
    assert row["close_requested"] is False


async def test_reduce_only_rejection_does_not_close_when_broker_still_shows_a_position(om, db_session):
    """The rejection alone is suggestive, not proof -- if the broker still
    reports a real position for the symbol, this must NOT guess and close
    it; it should leave the order rejected for manual review instead."""
    broker = om.broker
    signal = SignalEvent(
        strategy_id="TEST_STRAT", bot_id=999, symbol="BTCUSDT",
        side=OrderSide.BUY, order_type=OrderType.MARKET,
        suggested_quantity=1.0, suggested_price=100.0,
    )
    await om.submit_entry(signal)
    await _drain(broker)
    await asyncio.sleep(0.1)

    snap = om.position_store.get(999, "BTCUSDT")
    assert snap is not None

    async def _still_has_position():
        return [{"symbol": "BTCUSDT", "positionAmt": 1.0}]
    broker.get_positions = _still_has_position

    async def _reject_reduce_only(*args, **kwargs):
        raise ReduceOnlyRejectedError('API HTTP Error: {"code":-2022,"msg":"ReduceOnly Order is rejected."}')
    broker.place_order = _reject_reduce_only

    await om.close_position(snap.id, reason=ExitReason.MANUAL)
    await _drain(broker)

    # Left open -- not auto-closed on an unconfirmed guess.
    assert om.position_store.get(999, "BTCUSDT") is not None

    result = await db_session.execute(text("SELECT status FROM positions WHERE id = :id"), {"id": snap.id})
    row = result.mappings().fetchone()
    assert row["status"] == "OPEN"


async def test_flatten_retries_under_new_id_after_dead_prior_attempt(om, db_session):
    """
    Regression: _flatten_position's "already handled" check used to run
    *after* cancelling brackets, matching a bracket-to-cancel purely by
    position_id -- so it included this exit order's own not-yet-terminal
    row and tried to cancel it on every re-poll of the same close request.
    Combined with the deterministic per-(position, leg) client_order_id,
    once a prior attempt for a leg ended up dead (EXPIRED/CANCELED/
    REJECTED), the position could never retry that leg again -- the id
    stayed "already exists" forever. Confirmed live: a stuck exit order
    on a real position blocked every future close attempt for it.
    """
    broker = om.broker
    signal = SignalEvent(
        strategy_id="TEST_STRAT", bot_id=999, symbol="BTCUSDT",
        side=OrderSide.BUY, order_type=OrderType.MARKET,
        suggested_quantity=1.0, suggested_price=100.0,
    )
    await om.submit_entry(signal)
    await _drain(broker)
    await asyncio.sleep(0.1)

    snap = om.position_store.get(999, "BTCUSDT")
    assert snap is not None

    # Simulate a previous MANUAL close attempt that died before ever
    # reaching the exchange (e.g. a broker call failure, later reconciled
    # as dead by resolve_stale_orders).
    repo = TradingRepository(db_session)
    dead_id = f"NXS_EXIT_{snap.id}_MANUAL"
    await repo.create_pending_order({
        "client_order_id": dead_id,
        "bot_id": 999, "strategy_id": "TEST_STRAT", "symbol": "BTCUSDT",
        "side": OrderSide.SELL, "order_type": OrderType.MARKET,
        "status": OrderStatus.EXPIRED, "price": 100.0, "quantity": 1.0,
        "position_id": snap.id,
    })
    await db_session.commit()

    await om.close_position(snap.id, reason=ExitReason.MANUAL)
    await _drain(broker)
    await asyncio.sleep(0.1)

    # The dead row must not have blocked the retry -- position closes.
    assert om.position_store.get(999, "BTCUSDT") is None

    db_session.expire_all()
    orders = await repo.get_recent_orders(limit=50)
    retried = [o for o in orders if o.client_order_id == f"{dead_id}_R2"]
    assert len(retried) == 1
    assert retried[0].status == OrderStatus.FILLED


async def test_get_stale_orders_ignores_legitimately_resting_conditional_orders(db_session):
    """
    Regression: get_stale_orders() used to flag ANY PENDING_NEW/NEW order
    purely by age -- including a LIMIT/STOP_MARKET/TAKE_PROFIT_MARKET
    order that reached NEW (broker-acknowledged, genuinely resting) and
    is *supposed* to sit there indefinitely until its trigger price is
    hit. That falsely tripped monitor_loop's "reconciliation may be hung"
    alarm and wasted a broker call every reconciliation cycle for any
    resting close/bracket order older than the timeout -- confirmed live
    against a real, correctly-resting limit-close order. Only a still-
    PENDING_NEW order (no broker ack at all, any type) or a stale NEW
    MARKET order (which should fill within seconds) is actually stale.
    """
    repo = TradingRepository(db_session)
    old_time = utcnow() - timedelta(seconds=999)

    await repo.create_pending_order({
        "client_order_id": "TEST_STALE_RESTING_LIMIT",
        "bot_id": 999, "strategy_id": "TEST_STRAT", "symbol": "BTCUSDT",
        "side": OrderSide.SELL, "order_type": OrderType.LIMIT,
        "status": OrderStatus.NEW, "price": 100.0, "quantity": 1.0,
        "created_at": old_time,
    })
    await repo.create_pending_order({
        "client_order_id": "TEST_STALE_MARKET",
        "bot_id": 999, "strategy_id": "TEST_STRAT", "symbol": "BTCUSDT",
        "side": OrderSide.BUY, "order_type": OrderType.MARKET,
        "status": OrderStatus.NEW, "price": 100.0, "quantity": 1.0,
        "created_at": old_time,
    })
    await repo.create_pending_order({
        "client_order_id": "TEST_STALE_PENDING_LIMIT",
        "bot_id": 999, "strategy_id": "TEST_STRAT", "symbol": "BTCUSDT",
        "side": OrderSide.SELL, "order_type": OrderType.LIMIT,
        "status": OrderStatus.PENDING_NEW, "price": 100.0, "quantity": 1.0,
        "created_at": old_time,
    })

    stale_ids = {o.client_order_id for o in await repo.get_stale_orders(older_than_seconds=30)}
    assert "TEST_STALE_RESTING_LIMIT" not in stale_ids
    assert "TEST_STALE_MARKET" in stale_ids
    assert "TEST_STALE_PENDING_LIMIT" in stale_ids


async def test_racing_execution_report_does_not_close_a_freshly_opened_position(om):
    """
    Regression: Binance's user-data-stream can deliver a market order's
    fill notification before the placing REST call even returns. If that
    WS-delivered ExecutionReportEvent reaches on_execution_report() FIRST
    (opening the position and setting the order's position_id), and only
    THEN does _place_and_track's own post-ack bookkeeping run, that
    bookkeeping used to unconditionally overwrite the order's status back
    to NEW -- erasing the FILLED status the race-winning report had just
    set. Its own synthetic FILLED event (built from the same ack) would
    then no longer look like a duplicate, and on_execution_report would
    route it to _book_exit_fill (since position_id was already set),
    closing the just-opened position at a fabricated zero PnL. Confirmed
    live against a real BCHUSDC position.
    """
    broker = om.broker
    signal = SignalEvent(
        strategy_id="TEST_STRAT", bot_id=999, symbol="BTCUSDT",
        side=OrderSide.BUY, order_type=OrderType.MARKET,
        suggested_quantity=1.0, suggested_price=100.0,
    )

    # PaperBrokerClient always acks a MARKET order with status NEW and
    # fills it asynchronously (see its place_order) -- it can never
    # reproduce the live-only ordering this bug depends on, where
    # Binance's own REST ack already reports FILLED synchronously. So
    # this stubs a live-shaped ack directly for the entry order only,
    # letting real bracket placement afterward go through untouched.
    real_place_order = broker.place_order
    race_fired = False

    async def racing_place_order(*args, **kwargs):
        nonlocal race_fired
        if race_fired:
            return await real_place_order(*args, **kwargs)
        race_fired = True

        exchange_order_id = "race-test-order-1"
        # Simulate the broker's own async fill channel (Binance's
        # user-data-stream can deliver a market order's fill before the
        # placing REST call even returns -- a real, observed live
        # ordering) delivering this exact fill FIRST.
        race_event = ExecutionReportEvent(
            order_id=exchange_order_id,
            client_order_id=kwargs["client_order_id"],
            symbol=kwargs["symbol"],
            side=OrderSide(kwargs["side"]),
            status=OrderStatus.FILLED,
            filled_quantity=kwargs["quantity"],
            average_price=100.0,
        )
        await om.on_execution_report(race_event)
        # Only then does the synchronous REST ack "return", already FILLED.
        return {
            "exchange_order_id": exchange_order_id, "orderId": exchange_order_id,
            "status": "FILLED", "executedQty": str(kwargs["quantity"]), "avgPrice": "100.0",
        }

    broker.place_order = racing_place_order
    try:
        await om.submit_entry(signal)
        await _drain(broker)
        await asyncio.sleep(0.1)
    finally:
        broker.place_order = real_place_order

    snap = om.position_store.get(999, "BTCUSDT")
    assert snap is not None, "the race-winning WS fill should have opened the position"
    assert snap.size == 1.0
    assert snap.avg_entry_price == pytest.approx(100.0)


async def test_resolve_stale_orders_catches_a_silently_filled_resting_bracket(om, db_session):
    """
    Regression: get_stale_orders() deliberately excludes a resting
    LIMIT/STOP_MARKET/TAKE_PROFIT_MARKET order in NEW status (it's
    *supposed* to sit there -- see its docstring), but resolve_stale_orders()
    used to reuse that exact same narrow query for its own periodic
    broker re-verification, so a bracket order that silently reached a
    terminal status on the exchange (e.g. its fill's WS execution report
    was missed by a dropped user-data-stream connection) was never
    re-checked -- the position stayed stuck OPEN in the DB forever, with
    its Market Close button retried uselessly against a position that no
    longer existed on the exchange. Confirmed live against a real ETHUSDT
    position whose take-profit order filled for real on Binance.
    """
    broker = om.broker
    signal = SignalEvent(
        strategy_id="TEST_STRAT", bot_id=999, symbol="BTCUSDT",
        side=OrderSide.BUY, order_type=OrderType.MARKET,
        suggested_quantity=1.0, suggested_price=100.0,
    )
    await om.submit_entry(signal)
    await _drain(broker)
    await asyncio.sleep(0.1)

    snap = om.position_store.get(999, "BTCUSDT")
    assert snap is not None
    tp_client_order_id = f"NXS_EXIT_{snap.id}_TP"

    # Back-date the TP bracket so it's past the reconciliation age cutoff,
    # and stub the broker to report it as FILLED (as if it triggered on
    # the exchange while this process wasn't listening).
    repo = TradingRepository(db_session)
    old_time = utcnow() - timedelta(seconds=999)
    await db_session.execute(text(
        "UPDATE order_executions SET created_at = :t WHERE client_order_id = :cid"
    ), {"t": old_time, "cid": tp_client_order_id})
    await db_session.commit()

    async def stub_get_order(symbol, client_order_id):
        if client_order_id == tp_client_order_id:
            return {
                "orderId": "999999", "clientOrderId": client_order_id, "status": "FILLED",
                "executedQty": str(snap.size), "avgPrice": str(snap.take_profit_price),
            }
        return await broker.get_order(symbol, client_order_id)

    broker.get_order = stub_get_order

    await om.resolve_stale_orders()

    db_session.expire_all()
    order = await repo.get_order_by_client_id(tp_client_order_id)
    assert order.status == OrderStatus.FILLED

    assert om.position_store.get(999, "BTCUSDT") is None, "the position should now be closed"
    # Confirm via the DB directly that the position row was closed with a
    # real realized PnL (not left dangling OPEN).
    result = await db_session.execute(text("SELECT status, realized_pnl FROM positions WHERE id = :id"), {"id": snap.id})
    row = result.fetchone()
    assert row.status == PositionStatus.CLOSED.value
    assert row.realized_pnl == pytest.approx((snap.take_profit_price - snap.avg_entry_price) * snap.size, abs=0.01)


async def test_resolve_stale_orders_requires_repeated_misses_before_expiring_an_algo_order(om, db_session):
    """
    Regression: a single "broker has no record of this order" result used
    to be trusted as proof an order was dead. Binance's algo order book
    (where STOP_MARKET/TAKE_PROFIT_MARKET brackets actually live) has
    returned a false "not found" for a genuinely still-resting order
    three separate times in production (ETHUSDT, BCHUSDC twice, BTCUSDT)
    -- each one permanently orphaned a real, still-open position, since
    once EXPIRED an order is never reconciled again. Every order type now
    needs _DEAD_CHECK_THRESHOLD consecutive misses before being retired
    (this grace period used to apply only to STOP_MARKET/TAKE_PROFIT_MARKET,
    on the theory that a plain order's regular-book lookup never showed
    this flakiness -- but the real root cause turned out to be rate
    limiting, see test_binance_rest_client.py, which affects every
    endpoint identically, so the grace now applies uniformly).
    """
    broker = om.broker
    signal = SignalEvent(
        strategy_id="TEST_STRAT", bot_id=999, symbol="BTCUSDT",
        side=OrderSide.BUY, order_type=OrderType.MARKET,
        suggested_quantity=1.0, suggested_price=100.0,
    )
    await om.submit_entry(signal)
    await _drain(broker)
    await asyncio.sleep(0.1)

    snap = om.position_store.get(999, "BTCUSDT")
    assert snap is not None
    sl_client_order_id = f"NXS_EXIT_{snap.id}_SL"

    repo = TradingRepository(db_session)
    old_time = utcnow() - timedelta(seconds=999)
    await db_session.execute(text(
        "UPDATE order_executions SET created_at = :t WHERE client_order_id = :cid"
    ), {"t": old_time, "cid": sl_client_order_id})
    await db_session.commit()

    async def not_found(symbol, client_order_id):
        return None

    broker.get_order = not_found

    for expected_miss_count in (1, 2):
        await om.resolve_stale_orders()
        db_session.expire_all()
        order = await repo.get_order_by_client_id(sl_client_order_id)
        assert order.status == OrderStatus.NEW, f"should not expire before {om._DEAD_CHECK_THRESHOLD} misses"
        assert order.dead_check_count == expected_miss_count

    # The broker acknowledged this order (it has an exchange id), so even
    # the threshold-th "not found" must not retire it -- confirmed live,
    # expiring an acknowledged bracket let its later fill be dropped.
    await om.resolve_stale_orders()
    db_session.expire_all()
    order = await repo.get_order_by_client_id(sl_client_order_id)
    assert order.exchange_order_id
    assert order.status == OrderStatus.NEW
    assert order.dead_check_count == om._DEAD_CHECK_THRESHOLD
    assert "kept open" in (order.review_reason or "")

    # An order the broker never acknowledged is still retired at the threshold.
    await db_session.execute(text(
        "UPDATE order_executions SET exchange_order_id = NULL, dead_check_count = :n, last_checked_at = NULL "
        "WHERE client_order_id = :cid"
    ), {"n": om._DEAD_CHECK_THRESHOLD - 1, "cid": sl_client_order_id})
    await db_session.commit()
    await om.resolve_stale_orders()
    db_session.expire_all()
    order = await repo.get_order_by_client_id(sl_client_order_id)
    assert order.status == OrderStatus.EXPIRED
    assert order.dead_check_count == om._DEAD_CHECK_THRESHOLD


async def test_resolve_stale_orders_never_treats_a_failed_check_as_a_miss(om, db_session):
    """
    The actual root cause this whole investigation was about: a
    rate-limited (or otherwise failed) broker lookup must NOT be treated
    as evidence the order is gone. get_order() only returns None on a
    positively-confirmed OrderNotFoundError (see
    test_binance_rest_client.py) -- anything else must propagate, and
    resolve_stale_orders() must leave dead_check_count and status
    completely untouched when that happens, so a transient failure never
    contributes to expiring a real, still-resting order.
    """
    broker = om.broker
    signal = SignalEvent(
        strategy_id="TEST_STRAT", bot_id=999, symbol="BTCUSDT",
        side=OrderSide.BUY, order_type=OrderType.MARKET,
        suggested_quantity=1.0, suggested_price=100.0,
    )
    await om.submit_entry(signal)
    await _drain(broker)
    await asyncio.sleep(0.1)

    snap = om.position_store.get(999, "BTCUSDT")
    assert snap is not None
    sl_client_order_id = f"NXS_EXIT_{snap.id}_SL"

    repo = TradingRepository(db_session)
    old_time = utcnow() - timedelta(seconds=999)
    await db_session.execute(text(
        "UPDATE order_executions SET created_at = :t WHERE client_order_id = :cid"
    ), {"t": old_time, "cid": sl_client_order_id})
    await db_session.commit()

    async def rate_limited(symbol, client_order_id):
        raise ExecutionError("Rate limited by Binance on /fapi/v1/algoOrder after 5 retries")

    broker.get_order = rate_limited

    for _ in range(om._DEAD_CHECK_THRESHOLD + 2):
        await om.resolve_stale_orders()
        db_session.expire_all()
        order = await repo.get_order_by_client_id(sl_client_order_id)
        assert order.status == OrderStatus.NEW, "a failed check is not evidence of anything -- must never expire"
        assert order.dead_check_count == 0, "a failed check must not be counted as a miss"


async def test_resolve_stale_orders_backs_off_once_an_order_is_confirmed_resting(om, db_session):
    """
    An order already positively confirmed resting shouldn't be
    re-verified against the broker again on the very next cycle -- that
    unbounded, ever-repeating polling of orders nothing was wrong with
    was itself the main source of the API load that triggered rate
    limiting in the first place. Once confirmed, it should back off to
    RECONCILE_RECHECK_INTERVAL_SECONDS.
    """
    broker = om.broker
    signal = SignalEvent(
        strategy_id="TEST_STRAT", bot_id=999, symbol="BTCUSDT",
        side=OrderSide.BUY, order_type=OrderType.MARKET,
        suggested_quantity=1.0, suggested_price=100.0,
    )
    await om.submit_entry(signal)
    await _drain(broker)
    await asyncio.sleep(0.1)

    snap = om.position_store.get(999, "BTCUSDT")
    assert snap is not None
    sl_client_order_id = f"NXS_EXIT_{snap.id}_SL"

    repo = TradingRepository(db_session)
    old_time = utcnow() - timedelta(seconds=999)
    await db_session.execute(text(
        "UPDATE order_executions SET created_at = :t WHERE client_order_id = :cid"
    ), {"t": old_time, "cid": sl_client_order_id})
    await db_session.commit()

    calls = {"n": 0}

    async def still_resting(symbol, client_order_id):
        calls["n"] += 1
        return {"orderId": "1", "clientOrderId": client_order_id, "status": "NEW", "executedQty": "0", "avgPrice": "0"}

    broker.get_order = still_resting

    await om.resolve_stale_orders()
    assert calls["n"] == 1
    db_session.expire_all()
    order = await repo.get_order_by_client_id(sl_client_order_id)
    assert order.last_checked_at is not None

    # Immediately reconciling again must skip this order entirely -- it
    # was just confirmed healthy, so it's not due for a recheck yet.
    await om.resolve_stale_orders()
    assert calls["n"] == 1, "a just-confirmed order must not be re-checked again immediately"


async def test_cancel_sibling_bracket_immediately_marks_it_canceled_in_the_db(om, db_session):
    """
    Previously a successful cancel_order() call against the broker was
    fire-and-forget: the DB row stayed NEW until some later
    reconciliation pass happened to notice it was gone. That's an
    unnecessary window where our own record was already stale the moment
    we caused it -- and every extra reconciliation check is exactly the
    kind of avoidable API call that contributed to rate limiting.
    """
    broker = om.broker
    signal = SignalEvent(
        strategy_id="TEST_STRAT", bot_id=999, symbol="BTCUSDT",
        side=OrderSide.BUY, order_type=OrderType.MARKET,
        suggested_quantity=1.0, suggested_price=100.0,
    )
    await om.submit_entry(signal)
    await _drain(broker)
    await asyncio.sleep(0.1)

    snap = om.position_store.get(999, "BTCUSDT")
    assert snap is not None
    tp_client_order_id = f"NXS_EXIT_{snap.id}_TP"
    sl_client_order_id = f"NXS_EXIT_{snap.id}_SL"

    cancelled = []
    real_cancel_order = broker.cancel_order

    async def spy_cancel_order(symbol, client_order_id):
        cancelled.append(client_order_id)
        return await real_cancel_order(symbol, client_order_id)

    broker.cancel_order = spy_cancel_order

    # Trigger the take-profit fill -- this should close the position and
    # cancel its sibling stop-loss bracket.
    tp_order = await TradingRepository(db_session).get_order_by_client_id(tp_client_order_id)
    event = ExecutionReportEvent(
        order_id="tp-fill", client_order_id=tp_client_order_id, symbol="BTCUSDT",
        side=OrderSide.SELL, status=OrderStatus.FILLED,
        filled_quantity=snap.size, average_price=snap.take_profit_price,
    )
    await om.on_execution_report(event)

    assert sl_client_order_id in cancelled
    db_session.expire_all()
    sl_order = await TradingRepository(db_session).get_order_by_client_id(sl_client_order_id)
    assert sl_order.status == OrderStatus.CANCELED, "should be reflected in the DB immediately, not left NEW"


@pytest.fixture
def scoped_broker_reconciliation(monkeypatch):
    """
    OrderManager.reconcile_broker_state() deliberately queries every
    non-terminal order account-wide via TradingRepository.get_open_orders
    (by design -- see its docstring, it must see the whole account in
    production). That is NOT safe to exercise directly against this test
    suite's shared, non-isolated DB (see conftest.py's own docstring):
    without scoping, it would also pull in every OTHER real bot's live
    orders and reconcile them against THIS test's stubbed/paper broker,
    which knows nothing about them -- every one looks "not found" and
    gets marked a step closer to (or all the way to) EXPIRED. Confirmed
    the hard way once already: an earlier, unscoped version of these
    tests wrongly EXPIRED 6 real, still-resting bracket orders belonging
    to the actual live trading engine sharing this database, repaired by
    hand afterward.

    Every test that calls om.reconcile_broker_state() directly must use
    this fixture, scoping TradingRepository.get_open_orders to this
    test's own bot_id=999 rows for its duration.
    """
    real_get_open_orders = TradingRepository.get_open_orders

    async def scoped(self, symbol=None):
        orders = await real_get_open_orders(self, symbol=symbol)
        return [o for o in orders if o.bot_id == 999]

    monkeypatch.setattr(TradingRepository, "get_open_orders", scoped)


async def test_reconcile_broker_state_resolves_a_db_open_order_the_broker_no_longer_shows(om, db_session, scoped_broker_reconciliation):
    """
    Direction 1 of OrderManager.reconcile_broker_state: an order the DB
    still considers open (NEW) but that no longer appears in the broker's
    open-order list must be resolved immediately -- the direct fix for a
    confirmed-live gap where a real fill's execution report lagged the
    broker's own state by several minutes under real load, with only the
    much slower resolve_stale_orders() backoff cadence eventually catching
    it. reconcile_broker_state must not wait for that -- it should apply
    the real (FILLED) status the moment it runs.
    """
    broker = om.broker
    signal = SignalEvent(
        strategy_id="TEST_STRAT", bot_id=999, symbol="BTCUSDT",
        side=OrderSide.BUY, order_type=OrderType.MARKET,
        suggested_quantity=1.0, suggested_price=100.0,
    )
    await om.submit_entry(signal)
    await _drain(broker)
    await asyncio.sleep(0.1)

    snap = om.position_store.get(999, "BTCUSDT")
    assert snap is not None
    tp_client_order_id = f"NXS_EXIT_{snap.id}_TP"

    # Back-date it past reconcile_broker_state's freshness gate (a
    # brand-new order may simply not have reached the broker yet).
    old_time = utcnow() - timedelta(seconds=999)
    await db_session.execute(text(
        "UPDATE order_executions SET created_at = :t WHERE client_order_id = :cid"
    ), {"t": old_time, "cid": tp_client_order_id})
    await db_session.commit()

    # The broker's open-order list no longer includes the TP bracket (as
    # if it had already filled on the exchange) -- only the SL leg is
    # still open.
    sl_client_order_id = f"NXS_EXIT_{snap.id}_SL"

    async def fake_get_open_orders(symbol=None):
        return [{"clientOrderId": sl_client_order_id, "symbol": "BTCUSDT", "status": "NEW"}]
    broker.get_open_orders = fake_get_open_orders

    async def stub_get_order(symbol, client_order_id):
        if client_order_id == tp_client_order_id:
            return {
                "orderId": "999999", "clientOrderId": client_order_id, "status": "FILLED",
                "executedQty": str(snap.size), "avgPrice": str(snap.take_profit_price),
            }
        return await broker.get_order(symbol, client_order_id)
    broker.get_order = stub_get_order

    await om.reconcile_broker_state()

    db_session.expire_all()
    repo = TradingRepository(db_session)
    order = await repo.get_order_by_client_id(tp_client_order_id)
    assert order.status == OrderStatus.FILLED
    assert om.position_store.get(999, "BTCUSDT") is None, "the position should now be closed"


async def test_reconcile_broker_state_does_not_touch_orders_too_fresh_to_judge(om, db_session, scoped_broker_reconciliation):
    """A just-created order may simply not have reached the broker's
    open-order list yet (the DB row is written before place_order() is
    even called) -- reconcile_broker_state must not treat that as
    evidence of anything and must not increment dead_check_count."""
    broker = om.broker
    signal = SignalEvent(
        strategy_id="TEST_STRAT", bot_id=999, symbol="BTCUSDT",
        side=OrderSide.BUY, order_type=OrderType.MARKET,
        suggested_quantity=1.0, suggested_price=100.0,
    )
    await om.submit_entry(signal)
    await _drain(broker)
    await asyncio.sleep(0.1)

    snap = om.position_store.get(999, "BTCUSDT")
    assert snap is not None
    # Brackets were just placed -- created_at is fresh (not backdated).

    async def empty_open_orders(symbol=None):
        return []  # broker shows nothing open at all
    broker.get_open_orders = empty_open_orders

    get_order_calls = []
    real_get_order = broker.get_order

    async def spy_get_order(symbol, client_order_id):
        get_order_calls.append(client_order_id)
        return await real_get_order(symbol, client_order_id)
    broker.get_order = spy_get_order

    await om.reconcile_broker_state()

    assert get_order_calls == [], "fresh orders must not be individually re-checked yet"
    repo = TradingRepository(db_session)
    tp_order = await repo.get_order_by_client_id(f"NXS_EXIT_{snap.id}_TP")
    assert tp_order.status == OrderStatus.NEW
    assert tp_order.dead_check_count == 0


async def test_reconcile_broker_state_flags_an_untracked_broker_order(om, db_session, scoped_broker_reconciliation):
    """
    Direction 2 of OrderManager.reconcile_broker_state: an order resting
    on the broker with no matching open row in the DB at all must be
    detected and surfaced (system_flags + a CRITICAL alert), not silently
    ignored -- confirmed live: 8 conditional orders resting on Binance
    with zero DB row, invisible to every dashboard view and to
    resolve_stale_orders() (which only ever checks orders it already
    knows about).
    """
    broker = om.broker

    async def untracked_open_orders(symbol=None):
        return [{
            # Not one of our own ids -- an NXS_EXIT_* order would be
            # repaired automatically (see _repair_untracked_exit_order).
            "clientOrderId": "web_manual_order_1", "symbol": "ETHUSDT",
            "side": "SELL", "type": "TAKE_PROFIT_MARKET", "status": "NEW",
        }]
    broker.get_open_orders = untracked_open_orders

    await om.reconcile_broker_state()

    result = await db_session.execute(text(
        "SELECT value FROM system_flags WHERE key = 'untracked_broker_orders_detected'"
    ))
    row = result.fetchone()
    assert row is not None and bool(row[0]) is True


async def test_reconcile_broker_state_clears_untracked_flag_once_resolved(om, db_session, scoped_broker_reconciliation):
    """The untracked-order flag must go back to False once the broker no
    longer shows anything the DB doesn't already know about -- it's a
    live signal, not a permanent scar."""
    broker = om.broker

    async def untracked_open_orders(symbol=None):
        return [{"clientOrderId": "web_manual_order_1", "symbol": "ETHUSDT", "status": "NEW"}]
    broker.get_open_orders = untracked_open_orders
    await om.reconcile_broker_state()

    async def nothing_open(symbol=None):
        return []
    broker.get_open_orders = nothing_open
    await om.reconcile_broker_state()

    result = await db_session.execute(text(
        "SELECT value FROM system_flags WHERE key = 'untracked_broker_orders_detected'"
    ))
    row = result.fetchone()
    assert row is not None and bool(row[0]) is False


async def test_get_current_equity_prefers_live_price_over_candle_close(db_session):
    """
    The drawdown kill switch needs prices fresh enough to react within a
    single candle, not just at candle close -- crypto can move a lot in
    a minute. get_current_equity(use_live_prices=True) should mark
    unrealized PnL against the latest WS tick (live_prices, written by
    trading_engine.py on every tick) when there is a fresh one, falling
    back to the last saved candle close otherwise. use_live_prices=False
    (the dashboard summary's existing behavior) must stay candle-only.
    """
    # A dedicated fake symbol, not a real traded pair -- candlesticks and
    # live_prices are shared, unscoped tables (not tagged by TEST_BOT_ID
    # like positions/orders), so a real symbol here risks colliding with
    # whatever the live trading_engine.py process is concurrently writing.
    symbol = "NXSTESTUSDT"
    repo = TradingRepository(db_session)

    await repo.create_position({
        "bot_id": 999, "strategy_id": "TEST_STRAT", "symbol": symbol,
        "side": PositionSide.LONG, "size": 1.0, "avg_entry_price": 100.0,
        "commission_paid": 0.0, "status": PositionStatus.OPEN,
    })
    try:
        await db_session.execute(text("""
            INSERT INTO candlesticks (symbol, timestamp, interval, open, high, low, close, volume)
            VALUES (:symbol, NOW(), '1m', 100, 106, 99, 105, 10)
        """), {"symbol": symbol})
        await db_session.commit()

        # This runs against the same shared, non-isolated DB the live
        # trading_engine.py process writes to (see conftest.py), so other
        # bots' real realized PnL/commission can shift the absolute
        # equity number between assertions -- assert the DELTA the live
        # tick introduces instead of an exact total, which is robust
        # regardless of concurrent live activity.

        # No live tick yet -- falls back to the candle close (105).
        equity_before_tick = await repo.get_current_equity(1000.0, use_live_prices=True)

        # A live tick arrives at 110 -- should now be preferred, adding
        # exactly $5 more unrealized PnL on this 1.0-size test position
        # (110 - 105 = 5) versus the candle-close-only figure.
        await repo.update_live_price(symbol, 110.0)
        await db_session.commit()
        equity_with_tick = await repo.get_current_equity(1000.0, use_live_prices=True)
        assert equity_with_tick - equity_before_tick == pytest.approx(5.0, abs=0.5)

        # Dashboard's existing (candle-only) path is unaffected by the tick.
        # abs tolerance (not pytest.approx's default relative one): this
        # runs against the live, actively-trading account, and the two
        # get_current_equity() calls above aren't atomic -- real
        # commission/realized PnL from concurrent live trades can shift
        # the ambient total by a few cents between them.
        equity_candle_only = await repo.get_current_equity(1000.0, use_live_prices=False)
        assert equity_candle_only == pytest.approx(equity_before_tick, abs=1.0)
    finally:
        # candlesticks/live_prices aren't scoped to TEST_BOT_ID, so the
        # autouse cleanup fixture won't touch them -- clean up explicitly.
        await db_session.execute(text("DELETE FROM candlesticks WHERE symbol = :symbol"), {"symbol": symbol})
        await db_session.execute(text("DELETE FROM live_prices WHERE symbol = :symbol"), {"symbol": symbol})
        await db_session.commit()


# ======================================================================
# D11 -- bracket-leg placement retry + naked-position guard sweep
# ======================================================================

async def _open_test_position(om, broker):
    """Shared setup: submit one entry signal and wait for it to fully
    open (position + both brackets), returning the resulting snapshot."""
    signal = SignalEvent(
        strategy_id="TEST_STRAT", bot_id=999, symbol="BTCUSDT",
        side=OrderSide.BUY, order_type=OrderType.MARKET,
        suggested_quantity=1.0, suggested_price=100.0,
    )
    await om.submit_entry(signal)
    await _drain(broker)
    await asyncio.sleep(0.1)
    snap = om.position_store.get(999, "BTCUSDT")
    assert snap is not None
    return snap


async def test_bracket_leg_retries_with_widening_trigger_after_placement_failure(om):
    """
    D11: a bracket leg that fails to place (e.g. Binance -2021 "would
    immediately trigger" because price moved past the trigger between
    fill and placement) must be retried with a widened trigger rather
    than left unarmed forever. Confirmed live: without this, 3 of 9 open
    positions ran with no stop-loss for hours.
    """
    broker = om.broker
    real_place_order = broker.place_order
    sl_attempts = []

    async def flaky_place_order(*args, **kwargs):
        if kwargs.get("order_type") == OrderType.STOP_MARKET.value:
            sl_attempts.append(kwargs.get("stop_price"))
            if len(sl_attempts) < 2:
                raise ExecutionError("simulated -2021 would immediately trigger")
        return await real_place_order(*args, **kwargs)

    broker.place_order = flaky_place_order
    try:
        snap = await _open_test_position(om, broker)
    finally:
        broker.place_order = real_place_order

    assert len(sl_attempts) == 2, "the SL leg should have been retried once after the first failure"
    assert sl_attempts[1] != sl_attempts[0], "the retry must use a widened trigger, not repeat the same one"

    sl_id = f"NXS_EXIT_{snap.id}_SL_R2"
    assert sl_id in broker.resting_orders, "the retried SL should now actually be resting on the broker"

    # Regression: the position row (and PositionStore) must be synced to
    # the ACTUAL widened trigger, not left showing the original, rejected
    # one -- previously _place_bracket_leg_with_retry only reported
    # True/False, so a widened retry's real price never made it back to
    # positions.stop_loss_price at all.
    synced_snap = om.position_store.get(999, "BTCUSDT")
    assert synced_snap.stop_loss_price == pytest.approx(sl_attempts[1])


async def test_bracket_leg_alerts_and_leaves_position_half_protected_after_exhausting_retries(om, monkeypatch):
    """
    When every retry attempt fails, the position must still open (its TP
    leg and the position itself are fine) but a CRITICAL alert must fire
    identifying exactly which leg is missing -- this is the "needs
    immediate manual review" fallback for when even the widened retries
    can't get a leg to rest.
    """
    broker = om.broker
    real_place_order = broker.place_order

    async def always_fail_sl(*args, **kwargs):
        if kwargs.get("order_type") == OrderType.STOP_MARKET.value:
            raise ExecutionError("simulated persistent rejection")
        return await real_place_order(*args, **kwargs)

    broker.place_order = always_fail_sl

    alerts = []

    async def fake_send_alert(title, message, level="critical"):
        alerts.append((title, message))

    monkeypatch.setattr("execution.oms.order_manager.send_alert", fake_send_alert)

    try:
        snap = await _open_test_position(om, broker)
    finally:
        broker.place_order = real_place_order

    assert snap is not None, "the position must still open even though its SL failed to arm"
    assert any("Missing Stop-Loss" in title for title, _ in alerts), (
        f"expected a half-protected-position alert, got: {alerts}"
    )
    # No SL order of any retry generation should be resting.
    assert not any(cid.startswith(f"NXS_EXIT_{snap.id}_SL") for cid in broker.resting_orders)
    # But the TP leg (unaffected by the mock) must still be armed.
    assert f"NXS_EXIT_{snap.id}_TP" in broker.resting_orders


async def test_guard_naked_positions_rearms_a_missing_leg(om, db_session):
    """
    Second half of the D11 fix: a leg that was live and later ended up
    dead for any OTHER reason (wrongly terminalized by reconciliation,
    manually cancelled on the exchange) must also be caught -- not just a
    leg that failed at initial placement time (covered by the test above).
    """
    broker = om.broker
    snap = await _open_test_position(om, broker)

    sl_id = f"NXS_EXIT_{snap.id}_SL"
    assert sl_id in broker.resting_orders

    # Simulate the SL having silently disappeared from the broker (e.g.
    # wrongly cancelled/expired by a buggy reconciliation cycle) while the
    # position is still open -- exactly the state a wrongly-terminalized
    # order would be in.
    broker.resting_orders.pop(sl_id)
    repo = TradingRepository(db_session)
    await repo.update_order(sl_id, status=OrderStatus.EXPIRED)
    db_session.expire_all()

    await om.guard_naked_positions()
    await _drain(broker)
    await asyncio.sleep(0.1)

    open_orders = await repo.get_open_orders(symbol="BTCUSDT")
    legs_present = {
        OrderManager._leg_from_client_order_id(o.client_order_id)
        for o in open_orders if o.position_id == snap.id
    }
    assert "SL" in legs_present, "the guard sweep should have re-armed the missing SL leg"
    assert any(
        o["order_type"] == OrderType.STOP_MARKET.value for o in broker.resting_orders.values()
    ), "a STOP_MARKET order should now actually be resting on the broker again"


async def test_guard_naked_positions_syncs_position_row_when_rearm_needs_a_widened_trigger(om, db_session):
    """
    Regression: when the naked-position guard's own re-arm attempt needs
    to retry at a widened trigger (same D11 mechanism as
    _place_bracket_leg_with_retry, just invoked from this sweep instead
    of initial placement), the position row's stop_loss_price/
    take_profit_price must be updated to the ACTUAL resting price -- not
    left at whatever was on file before the re-arm, which may no longer
    match what's really protecting the position on the broker.
    """
    broker = om.broker
    snap = await _open_test_position(om, broker)
    original_sl = snap.stop_loss_price

    sl_id = f"NXS_EXIT_{snap.id}_SL"
    assert sl_id in broker.resting_orders
    broker.resting_orders.pop(sl_id)
    repo = TradingRepository(db_session)
    await repo.update_order(sl_id, status=OrderStatus.EXPIRED)
    db_session.expire_all()

    real_place_order = broker.place_order
    sl_rearm_attempts = []

    async def flaky_rearm(*args, **kwargs):
        if kwargs.get("order_type") == OrderType.STOP_MARKET.value:
            sl_rearm_attempts.append(kwargs.get("stop_price"))
            if len(sl_rearm_attempts) < 2:
                raise ExecutionError("simulated -2021 would immediately trigger")
        return await real_place_order(*args, **kwargs)

    broker.place_order = flaky_rearm
    try:
        await om.guard_naked_positions()
        await _drain(broker)
        await asyncio.sleep(0.1)
    finally:
        broker.place_order = real_place_order

    assert len(sl_rearm_attempts) == 2, "the re-arm itself should have needed one retry"
    assert sl_rearm_attempts[1] != original_sl, "the widened retry must differ from the original trigger"

    position = await db_session.get(Position, snap.id)
    assert position.stop_loss_price == pytest.approx(sl_rearm_attempts[1])

    synced_snap = om.position_store.get(999, "BTCUSDT")
    assert synced_snap.stop_loss_price == pytest.approx(sl_rearm_attempts[1])


async def test_guard_naked_positions_is_a_no_op_when_both_legs_are_present(om):
    """The common case: nothing missing, nothing to do, no spurious re-arms."""
    broker = om.broker
    snap = await _open_test_position(om, broker)
    resting_before = dict(broker.resting_orders)

    await om.guard_naked_positions()
    await _drain(broker)

    assert broker.resting_orders.keys() == resting_before.keys()


async def test_guard_naked_positions_does_not_rearm_stop_loss_when_disabled(om, db_session):
    """A bot with stop_loss_enabled=False has no SL leg by design -- the
    naked-position guard must not treat that as something to fix, or it
    would silently fight the user's own Create Bot toggle."""
    await db_session.execute(text("UPDATE bot_configs SET stop_loss_enabled = false WHERE bot_id = 999"))
    await db_session.commit()

    broker = om.broker
    snap = await _open_test_position(om, broker)
    resting_before = dict(broker.resting_orders)

    await om.guard_naked_positions()
    await _drain(broker)

    assert broker.resting_orders.keys() == resting_before.keys(), \
        "guard should not have placed a stop-loss the bot deliberately disabled"


# ======================================================================
# D4/D5 -- atomic place-then-cancel replace (TP/SL edit and flatten)
# ======================================================================

async def test_update_take_profit_leaves_old_order_live_when_replacement_fails(om, db_session):
    """
    Previously this cancelled the old TP and wrote the new price / cleared
    the pending flag FIRST, then placed the replacement -- so a placement
    failure left Binance with no TP at all while the DB still reported the
    new price as live, and the already-cleared pending flag meant the next
    poll cycle would never retry it. Now: place-then-cancel, so a failure
    here must leave the OLD order resting and the pending request in place.
    """
    broker = om.broker
    snap = await _open_test_position(om, broker)
    old_tp_id = f"NXS_EXIT_{snap.id}_TP"
    assert old_tp_id in broker.resting_orders

    repo = TradingRepository(db_session)
    await repo.update_position(snap.id, pending_take_profit_price=115.0)
    db_session.expire_all()

    real_place_order = broker.place_order

    async def failing_place_order(*args, **kwargs):
        if kwargs.get("order_type") == OrderType.TAKE_PROFIT_MARKET.value:
            raise ExecutionError("simulated replacement placement failure")
        return await real_place_order(*args, **kwargs)

    broker.place_order = failing_place_order
    try:
        await om.update_take_profit(snap.id, 115.0)
        await _drain(broker)
        await asyncio.sleep(0.1)
    finally:
        broker.place_order = real_place_order

    # Old order must still be resting, completely untouched.
    assert old_tp_id in broker.resting_orders

    position = await db_session.get(Position, snap.id)
    db_session.expire(position)
    position = await db_session.get(Position, snap.id)
    assert position.take_profit_price == pytest.approx(110.0), "DB price must NOT have moved to the failed new value"
    assert position.pending_take_profit_price == pytest.approx(115.0), (
        "the pending request must stay set so the next poll cycle retries it -- "
        "clearing it here would silently drop the user's edit forever"
    )


async def test_update_take_profit_succeeds_normally_when_replacement_placement_works(om, db_session):
    """Sanity check the happy path still works exactly as before the D4/D5 reordering."""
    broker = om.broker
    snap = await _open_test_position(om, broker)
    old_tp_id = f"NXS_EXIT_{snap.id}_TP"

    await om.update_take_profit(snap.id, 120.0)
    await _drain(broker)
    await asyncio.sleep(0.1)

    assert old_tp_id not in broker.resting_orders
    new_tp_id = f"NXS_EXIT_{snap.id}_TP_R2"
    assert new_tp_id in broker.resting_orders

    position = await db_session.get(Position, snap.id)
    db_session.expire(position)
    position = await db_session.get(Position, snap.id)
    assert position.take_profit_price == pytest.approx(120.0)
    assert position.pending_take_profit_price is None


async def test_flatten_leaves_brackets_untouched_when_close_order_placement_fails(om, db_session):
    """
    Same D4/D5 fix applied to closing a position: if the close order
    itself can't be placed, the existing SL/TP brackets must be left
    exactly as they were -- never cancel real protection to make room for
    a close order that then never actually landed.
    """
    broker = om.broker
    snap = await _open_test_position(om, broker)
    sl_id = f"NXS_EXIT_{snap.id}_SL"
    tp_id = f"NXS_EXIT_{snap.id}_TP"
    assert sl_id in broker.resting_orders and tp_id in broker.resting_orders

    real_place_order = broker.place_order

    async def failing_place_order(*args, **kwargs):
        if kwargs.get("order_type") == OrderType.MARKET.value and kwargs.get("reduce_only"):
            raise ExecutionError("simulated close-order placement failure")
        return await real_place_order(*args, **kwargs)

    broker.place_order = failing_place_order
    try:
        await om.close_position(snap.id, reason=ExitReason.MANUAL)
        await _drain(broker)
        await asyncio.sleep(0.1)
    finally:
        broker.place_order = real_place_order

    assert sl_id in broker.resting_orders, "SL must still be resting -- the failed close must not have cancelled it"
    assert tp_id in broker.resting_orders, "TP must still be resting -- the failed close must not have cancelled it"
    assert om.position_store.get(999, "BTCUSDT") is not None, "position must still be open"


# ======================================================================
# Terminal-state reconciliation reopen (S-1 item 5 / D2)
# ======================================================================

async def test_reconciliation_reopens_a_wrongly_terminalized_order_still_resting_on_broker(om, db_session, monkeypatch):
    """
    A DB row wrongly marked EXPIRED (e.g. by a rate-limit misread) that
    the broker proves is still genuinely resting must be reopened with an
    audit trail, not left permanently and silently dead -- this is the
    "terminal states become provisional, not absolute" item from S-1 in
    ORDER_LIFECYCLE_AUDIT.md.
    """
    broker = om.broker
    snap = await _open_test_position(om, broker)
    sl_id = f"NXS_EXIT_{snap.id}_SL"
    assert sl_id in broker.resting_orders, "SL genuinely still resting on the broker"

    repo = TradingRepository(db_session)
    await repo.update_order(sl_id, status=OrderStatus.EXPIRED, dead_check_count=3)
    db_session.expire_all()

    alerts = []

    async def fake_send_alert(title, message, level="critical"):
        alerts.append((title, message))

    monkeypatch.setattr("execution.oms.order_manager.send_alert", fake_send_alert)

    order = await repo.get_order_by_client_id(sl_id)
    await om._reconcile_one_order(order)

    db_session.expire_all()
    reopened = await repo.get_order_by_client_id(sl_id)
    assert reopened.status == OrderStatus.NEW
    assert "reconcile-reopened" in (reopened.review_reason or "")
    assert any("Reopened by Reconciliation" in title for title, _ in alerts)


async def test_reconciliation_does_not_reopen_a_genuinely_rejected_order(om, db_session):
    """
    REJECTED is deliberately excluded from reconcile-reopen: it reflects
    the broker's own explicit refusal, not an inference this app made, so
    it's far less likely to be spuriously wrong (see
    OrderStateMachine._RECONCILE_REOPEN_TRANSITIONS). Even in the
    artificial case where the DB says REJECTED but the broker still shows
    the order resting (never expected in practice -- constructed here
    purely to prove the exclusion is actually enforced, not just documented),
    reconciliation must refuse to reopen it.
    """
    broker = om.broker
    snap = await _open_test_position(om, broker)
    sl_id = f"NXS_EXIT_{snap.id}_SL"
    assert sl_id in broker.resting_orders

    repo = TradingRepository(db_session)
    await repo.update_order(sl_id, status=OrderStatus.REJECTED, dead_check_count=0)
    db_session.expire_all()

    order = await repo.get_order_by_client_id(sl_id)
    await om._reconcile_one_order(order)

    db_session.expire_all()
    still = await repo.get_order_by_client_id(sl_id)
    assert still.status == OrderStatus.REJECTED, "REJECTED must never be reconcile-reopened, even if the broker shows it resting"


# ======================================================================
# Application restart recovery
# ======================================================================

async def test_restart_recovery_reloads_open_position_and_resumes_management(om, db_session):
    """
    Simulates a process restart: a fresh PositionStore/OrderManager pair
    (same broker connection -- the exchange doesn't forget what's resting
    just because this process did) must reload the still-open position
    from the DB and be able to correctly manage it afterward (e.g. close
    it), exactly as trading_engine.start() does via
    position_store.load_from_db() before processing any new signal.
    """
    broker = om.broker
    snap = await _open_test_position(om, broker)

    fresh_store = PositionStore()
    await fresh_store.load_from_db()
    fresh_manager = OrderManager(broker, om.risk_manager, fresh_store, om.mark_prices)

    recovered = fresh_store.get(999, "BTCUSDT")
    assert recovered is not None, "restart recovery must reload the open position from the DB"
    assert recovered.id == snap.id
    assert recovered.avg_entry_price == pytest.approx(100.0)

    await fresh_manager.close_position(recovered.id, reason=ExitReason.MANUAL)
    await _drain(broker)
    await asyncio.sleep(0.1)

    assert fresh_store.get(999, "BTCUSDT") is None
    position = await db_session.get(Position, snap.id)
    db_session.expire(position)
    position = await db_session.get(Position, snap.id)
    assert position.status == PositionStatus.CLOSED


async def test_restart_recovery_resolves_an_order_left_ambiguous_by_a_crash(om, db_session):
    """
    A crash between recording a PENDING_NEW intent and this process
    learning the broker's real answer must be resolved on restart by
    resolve_stale_orders(), not left stuck forever -- the same recovery
    sequence trading_engine.start() runs (position_store.load_from_db() +
    resolve_stale_orders()) before processing any new signal.
    """
    broker = om.broker
    repo = TradingRepository(db_session)

    # Simulate an order that genuinely reached and rested on the broker,
    # but this process crashed before ever recording that outcome (or,
    # for a resting order type, simply hadn't triggered yet).
    client_order_id = "NXS_restart_test_1"
    await broker.place_order(
        "BTCUSDT", "SELL", OrderType.STOP_MARKET.value, 1.0, client_order_id,
        stop_price=90.0, reduce_only=True,
    )
    await repo.create_pending_order({
        "client_order_id": client_order_id,
        "bot_id": 999, "strategy_id": "TEST_STRAT", "symbol": "BTCUSDT",
        "side": OrderSide.SELL, "order_type": OrderType.STOP_MARKET,
        "status": OrderStatus.PENDING_NEW, "price": 90.0, "quantity": 1.0,
        "created_at": utcnow() - timedelta(seconds=60),
    })
    await db_session.commit()

    # "Restart": a fresh OrderManager runs the same startup recovery a
    # real process restart does.
    fresh_store = PositionStore()
    await fresh_store.load_from_db()
    fresh_manager = OrderManager(broker, om.risk_manager, fresh_store, om.mark_prices)
    await fresh_manager.resolve_stale_orders()

    db_session.expire_all()
    order = await repo.get_order_by_client_id(client_order_id)
    assert order.status == OrderStatus.NEW, (
        "the order was genuinely resting on the broker the whole time -- restart "
        "recovery must discover that via resolve_stale_orders(), not leave it "
        "stuck PENDING_NEW forever"
    )


# ======================================================================
# Concurrency -- true concurrent submit_entry calls (D8/R2)
# ======================================================================

async def test_concurrent_submit_entry_calls_do_not_create_duplicate_positions(om, db_session):
    """
    Two near-simultaneous signals for the same (bot_id, symbol) must never
    both result in a live entry -- the per-key lock plus the pending-entry
    marker (PositionStore.mark_pending) must serialize them, closing the
    gap the plain idempotency-key dedup alone doesn't cover (a duplicate
    landing just outside the 1s idempotency-key bucket). Uses real
    asyncio.gather (true interleaving), not two sequential awaits.
    """
    broker = om.broker
    signal = SignalEvent(
        strategy_id="TEST_STRAT", bot_id=999, symbol="BTCUSDT",
        side=OrderSide.BUY, order_type=OrderType.MARKET,
        suggested_quantity=1.0, suggested_price=100.0,
    )

    await asyncio.gather(om.submit_entry(signal), om.submit_entry(signal))
    await _drain(broker)
    await asyncio.sleep(0.1)

    repo = TradingRepository(db_session)
    orders = await repo.get_recent_orders(limit=50)
    buy_entries = [o for o in orders if o.bot_id == 999 and o.side == OrderSide.BUY and "EXIT" not in o.client_order_id]
    assert len(buy_entries) == 1, f"expected exactly one entry order, got {len(buy_entries)}"

    assert om.position_store.open_count() == 1


async def test_concurrent_close_and_take_profit_update_do_not_corrupt_state(om, db_session):
    """
    A dashboard "Edit Take Profit" and a "Close Position" request arriving
    at almost the same instant for the same position must be serialized,
    not interleaved -- whichever wins, the position must end up in a
    single, consistent state (closed, or open with a validly-updated TP),
    never a torn mix of both attempts' side effects.
    """
    broker = om.broker
    snap = await _open_test_position(om, broker)

    await asyncio.gather(
        om.update_take_profit(snap.id, 130.0),
        om.close_position(snap.id, reason=ExitReason.MANUAL),
    )
    await _drain(broker)
    await asyncio.sleep(0.1)

    repo = TradingRepository(db_session)
    open_orders = await repo.get_open_orders(symbol="BTCUSDT")
    this_position_orders = [o for o in open_orders if o.position_id == snap.id]
    # Whatever the outcome, there must not be more than one live order per
    # leg family left resting -- no duplicate/overlapping brackets from a
    # torn interleaving of the two requests.
    seen_bases = set()
    for o in this_position_orders:
        base = o.client_order_id.split("_R")[0]
        assert base not in seen_bases, f"duplicate live order family: {o.client_order_id}"
        seen_bases.add(base)


async def test_recover_closed_position_books_a_missed_exit_fill(om, db_session):
    """
    A position the broker reports flat while our ledger still has it open
    (its exit fill was dropped) is booked from the broker's own trade
    history: realized PnL net of the exit fee, closed at the real fill
    time, a FILLED ..._RECOVERED order row, and every order still live for
    it cancelled.
    """
    broker = om.broker
    signal = SignalEvent(
        strategy_id="TEST_STRAT", bot_id=999, symbol="BTCUSDT",
        side=OrderSide.BUY, order_type=OrderType.MARKET,
        suggested_quantity=1.0, suggested_price=100.0,
    )
    await om.submit_entry(signal)
    await _drain(broker)
    await asyncio.sleep(0.1)
    snap = om.position_store.get(999, "BTCUSDT")
    assert snap is not None

    fill_ms = to_epoch_ms(utcnow() + timedelta(minutes=5))

    async def trades(symbol, start_time_ms):
        return [
            {"side": "BUY", "qty": "1.0", "price": "100.0", "commission": "0.05", "commissionAsset": "USDT", "time": start_time_ms + 5000, "orderId": 1},
            {"side": "SELL", "qty": "1.0", "price": "108.0", "commission": "0.06", "commissionAsset": "USDT", "time": fill_ms, "orderId": 2},
        ]

    broker.get_account_trades = trades
    assert await om.recover_closed_position(snap) is True
    await _drain(broker)

    db_session.expire_all()
    position = await db_session.get(Position, snap.id)
    assert position.status == PositionStatus.CLOSED
    assert position.realized_pnl == pytest.approx(8.0 - 0.06)
    assert abs((position.closed_at - (utcnow() + timedelta(minutes=5))).total_seconds()) < 5
    assert om.position_store.get(999, "BTCUSDT") is None

    repo = TradingRepository(db_session)
    recovered = await repo.get_order_by_client_id(f"NXS_EXIT_{snap.id}_RECOVERED")
    assert recovered.status == OrderStatus.FILLED
    assert recovered.avg_fill_price == pytest.approx(108.0)
    assert recovered.commission_paid == pytest.approx(0.06)
    still_open = [o for o in await repo.get_open_orders(symbol="BTCUSDT") if o.position_id == snap.id]
    assert still_open == []
    assert not any(cid.startswith(f"NXS_EXIT_{snap.id}_") for cid in broker.resting_orders)


async def test_recover_closed_position_leaves_an_unexplained_mismatch_alone(om, db_session):
    broker = om.broker
    signal = SignalEvent(
        strategy_id="TEST_STRAT", bot_id=999, symbol="BTCUSDT",
        side=OrderSide.BUY, order_type=OrderType.MARKET,
        suggested_quantity=1.0, suggested_price=100.0,
    )
    await om.submit_entry(signal)
    await _drain(broker)
    await asyncio.sleep(0.1)
    snap = om.position_store.get(999, "BTCUSDT")

    async def partial(symbol, start_time_ms):
        return [{"side": "SELL", "qty": "0.4", "price": "108.0", "commission": "0.02", "commissionAsset": "USDT", "time": start_time_ms + 9000, "orderId": 3}]

    broker.get_account_trades = partial
    assert await om.recover_closed_position(snap) is False
    db_session.expire_all()
    position = await db_session.get(Position, snap.id)
    assert position.status == PositionStatus.OPEN
    assert om.position_store.get(999, "BTCUSDT") is not None


async def _open_position_for_repair(om):
    signal = SignalEvent(
        strategy_id="TEST_STRAT", bot_id=999, symbol="BTCUSDT",
        side=OrderSide.BUY, order_type=OrderType.MARKET,
        suggested_quantity=1.0, suggested_price=100.0,
    )
    await om.submit_entry(signal)
    await _drain(om.broker)
    await asyncio.sleep(0.1)
    return om.position_store.get(999, "BTCUSDT")


async def test_untracked_duplicate_bracket_is_cancelled(om, db_session):
    """A wrongly-expired TP still resting next to its tracked replacement is a
    duplicate: cancel it, keep the tracked one."""
    snap = await _open_position_for_repair(om)
    repo = TradingRepository(db_session)
    stale_id = f"NXS_EXIT_{snap.id}_TP_R9"
    await repo.create_pending_order({
        "client_order_id": stale_id, "bot_id": 999, "strategy_id": "TEST_STRAT", "symbol": "BTCUSDT",
        "side": OrderSide.SELL, "order_type": OrderType.TAKE_PROFIT_MARKET, "status": OrderStatus.EXPIRED,
        "price": 110.0, "quantity": 1.0, "position_id": snap.id, "leg": "TP", "exchange_order_id": "stale-1",
    })
    assert await om._repair_untracked_exit_order({"clientOrderId": stale_id, "symbol": "BTCUSDT"}) is True
    await _drain(om.broker)
    db_session.expire_all()
    assert (await repo.get_order_by_client_id(stale_id)).status == OrderStatus.CANCELED
    assert (await repo.get_order_by_client_id(f"NXS_EXIT_{snap.id}_TP")).status == OrderStatus.NEW


async def test_untracked_bracket_with_no_live_replacement_is_reopened(om, db_session):
    snap = await _open_position_for_repair(om)
    repo = TradingRepository(db_session)
    tp_id = f"NXS_EXIT_{snap.id}_TP"
    await repo.update_order(tp_id, status=OrderStatus.EXPIRED)
    assert await om._repair_untracked_exit_order({"clientOrderId": tp_id, "symbol": "BTCUSDT"}) is True
    db_session.expire_all()
    order = await repo.get_order_by_client_id(tp_id)
    assert order.status == OrderStatus.NEW and "reopened" in order.review_reason


async def test_untracked_bracket_for_a_closed_position_is_cancelled(om, db_session):
    snap = await _open_position_for_repair(om)
    repo = TradingRepository(db_session)
    tp_id = f"NXS_EXIT_{snap.id}_TP"
    await repo.update_position(snap.id, status=PositionStatus.CLOSED)
    await repo.update_order(tp_id, status=OrderStatus.EXPIRED)
    assert await om._repair_untracked_exit_order({"clientOrderId": tp_id, "symbol": "BTCUSDT"}) is True
    await _drain(om.broker)
    db_session.expire_all()
    assert (await repo.get_order_by_client_id(tp_id)).status == OrderStatus.CANCELED
    assert tp_id not in om.broker.resting_orders


async def test_foreign_untracked_order_is_left_for_the_alert(om):
    assert await om._repair_untracked_exit_order({"clientOrderId": "web_manual_123", "symbol": "BTCUSDT"}) is False


async def test_entry_above_the_exchange_max_quantity_is_capped(om, db_session):
    """Confirmed live: AIUSDT entries above MARKET_LOT_SIZE maxQty were
    rejected (-4005) every minute. The OMS now sends the maximum instead."""
    broker = om.broker

    async def max_qty(symbol, order_type="MARKET"):
        return 0.4
    broker.get_max_quantity = max_qty

    await om.submit_entry(SignalEvent(
        strategy_id="TEST_STRAT", bot_id=999, symbol="BTCUSDT",
        side=OrderSide.BUY, order_type=OrderType.MARKET,
        suggested_quantity=1.0, suggested_price=100.0,
    ))
    await _drain(broker)
    await asyncio.sleep(0.1)

    entry_qty = (await db_session.execute(text(
        "SELECT quantity FROM order_executions WHERE bot_id = 999 AND leg = 'ENTRY'"
    ))).scalar()
    assert entry_qty == pytest.approx(0.4)
    assert om.position_store.get(999, "BTCUSDT").size == pytest.approx(0.4)


async def test_definitive_exchange_rejection_is_recorded_immediately(om, db_session):
    """A rule violation Binance refuses outright is REJECTED at once and
    frees the bot for its next signal -- not left PENDING_NEW for
    reconciliation to expire a minute later."""
    from core.exceptions import OrderRejectedError
    broker = om.broker

    async def reject(**kwargs):
        raise OrderRejectedError('API HTTP Error: {"code":-4005,"msg":"Quantity greater than max quantity."}')
    broker.place_order = reject

    await om.submit_entry(SignalEvent(
        strategy_id="TEST_STRAT", bot_id=999, symbol="BTCUSDT",
        side=OrderSide.BUY, order_type=OrderType.MARKET,
        suggested_quantity=1.0, suggested_price=100.0,
    ))

    row = (await db_session.execute(text(
        "SELECT status, rejection_reason FROM order_executions WHERE bot_id = 999 AND leg = 'ENTRY'"
    ))).mappings().fetchone()
    assert row["status"] == "REJECTED"
    assert "-4005" in row["rejection_reason"]
    assert om.position_store.is_flat(999, "BTCUSDT")


async def test_position_keeps_the_fee_of_every_partial_entry_fill(om, db_session):
    """An entry filled in pieces: the position's commission must be the
    whole order's fee, not just the last piece's (confirmed live: 21
    positions under-stated their opening fee this way)."""
    broker = om.broker

    async def resting_ack(**kwargs):
        return {"orderId": "77", "clientOrderId": kwargs["client_order_id"], "status": "NEW",
                "executedQty": "0", "avgPrice": "0"}
    broker.place_order = resting_ack

    await om.submit_entry(SignalEvent(
        strategy_id="TEST_STRAT", bot_id=999, symbol="BTCUSDT",
        side=OrderSide.BUY, order_type=OrderType.MARKET,
        suggested_quantity=1.0, suggested_price=100.0,
    ))
    cid = (await db_session.execute(text(
        "SELECT client_order_id FROM order_executions WHERE bot_id = 999 AND leg = 'ENTRY'"
    ))).scalar()

    await om.on_execution_report(ExecutionReportEvent(
        order_id="77", client_order_id=cid, symbol="BTCUSDT", side=OrderSide.BUY,
        status=OrderStatus.PARTIALLY_FILLED, filled_quantity=0.4, average_price=100.0,
        last_filled_quantity=0.4, last_filled_price=100.0, commission_paid=0.02,
    ))
    await om.on_execution_report(ExecutionReportEvent(
        order_id="77", client_order_id=cid, symbol="BTCUSDT", side=OrderSide.BUY,
        status=OrderStatus.FILLED, filled_quantity=1.0, average_price=100.0,
        last_filled_quantity=0.6, last_filled_price=100.0, commission_paid=0.03,
    ))
    db_session.expire_all()

    snap = om.position_store.get(999, "BTCUSDT")
    position = await db_session.get(Position, snap.id)
    assert position.commission_paid == pytest.approx(0.05)


# ---------------------------------------------------------------------------
# Portfolio exposure limits count entries that haven't filled yet (C4 in the
# 2026-09-29 safety audit). Live, three entries sent within three seconds
# each passed the concurrent-position check against the same filled-only
# count, and the book reached 51/50.
# ---------------------------------------------------------------------------
EXPOSURE_SYMBOLS = [f"ZZEXP{i}USDT" for i in range(5)]


def _entry(symbol: str) -> SignalEvent:
    return SignalEvent(
        strategy_id="TEST_STRAT", bot_id=999, symbol=symbol,
        side=OrderSide.BUY, order_type=OrderType.MARKET,
        suggested_quantity=1.0, suggested_price=100.0,
    )


def _preload_open_positions(om, count: int) -> None:
    """Puts `count` already-open positions in the ledger (memory only)."""
    for i in range(count):
        symbol = f"ZZOPEN{i}USDT"
        om.position_store._cache[(999, symbol)] = PositionSnapshot(
            id=-(i + 1), bot_id=999, strategy_id="TEST_STRAT", symbol=symbol, side="LONG",
            size=1.0, avg_entry_price=100.0, take_profit_price=None, stop_loss_price=None,
        )


def _hold_fills(om, monkeypatch) -> asyncio.Event:
    """Market fills wait until the returned event is set -- a real exchange's
    fill arrives after the ack, which is the window the limits must cover."""
    broker = om.broker
    release = asyncio.Event()
    real_settle = broker._settle_fill

    async def delayed_settle(order, fill_price):
        await release.wait()
        await real_settle(order, fill_price)

    monkeypatch.setattr(broker, "_settle_fill", delayed_settle)
    return release


async def test_concurrent_position_limit_counts_unfilled_entries(om, monkeypatch):
    release = _hold_fills(om, monkeypatch)
    _preload_open_positions(om, 3)  # limit is 4 (see the om fixture): one slot left

    outcomes = [await om.submit_entry(_entry(sym)) for sym in EXPOSURE_SYMBOLS]

    placed = [o for o in outcomes if o.client_order_id]
    blocked = [o for o in outcomes if o.blocked_reason]
    assert len(placed) == 1
    assert len(blocked) == 4 and all("Max concurrent positions" in o.blocked_reason for o in blocked)
    assert om.position_store.committed_count() == 4

    release.set()
    await _drain(om.broker)
    await asyncio.sleep(0.1)
    # The fill turns the reservation into an open position -- counted once.
    assert om.position_store.open_count() == 4
    assert om.position_store.committed_count() == 4


async def test_simultaneous_entries_for_different_positions_cannot_overshoot(om, monkeypatch):
    release = _hold_fills(om, monkeypatch)
    _preload_open_positions(om, 3)

    outcomes = await asyncio.gather(*(om.submit_entry(_entry(sym)) for sym in EXPOSURE_SYMBOLS))

    assert sum(1 for o in outcomes if o.client_order_id) == 1
    release.set()
    await _drain(om.broker)


async def test_aggregate_notional_limit_counts_unfilled_entries(om, monkeypatch):
    release = _hold_fills(om, monkeypatch)

    async def fixed_baseline():
        return 10000.0

    monkeypatch.setattr(om, "_get_daily_equity_baseline", fixed_baseline)
    om.risk_manager.limits.max_concurrent_positions = 100
    # Cap = 0.00125 x $10,000 equity x 20x reference leverage = $250: two $100 entries fit.
    om.risk_manager.limits.max_aggregate_notional_pct = 0.00125

    outcomes = [await om.submit_entry(_entry(sym)) for sym in EXPOSURE_SYMBOLS]

    assert sum(1 for o in outcomes if o.client_order_id) == 2
    assert all("Aggregate notional" in o.blocked_reason for o in outcomes if o.blocked_reason)
    assert om.position_store.committed_notional(om.mark_prices) == pytest.approx(200.0)
    release.set()
    await _drain(om.broker)


async def test_rejected_entry_releases_its_reservation(om, monkeypatch):
    _preload_open_positions(om, 3)
    broker = om.broker
    real_place = broker.place_order
    calls = {"n": 0}

    async def reject_first(*args, **kwargs):
        calls["n"] += 1
        if calls["n"] == 1:
            raise OrderRejectedError("API HTTP Error: -2019 Margin is insufficient.")
        return await real_place(*args, **kwargs)

    monkeypatch.setattr(broker, "place_order", reject_first)

    first = await om.submit_entry(_entry(EXPOSURE_SYMBOLS[0]))
    assert first.client_order_id  # an order was created, then rejected by the exchange
    assert om.position_store.committed_count() == 3  # ...and its slot was given back

    second = await om.submit_entry(_entry(EXPOSURE_SYMBOLS[1]))
    assert second.client_order_id
    await _drain(broker)


# ---------------------------------------------------------------------------
# Bracket retries (H1 in the 2026-09-29 safety audit): a retry must move the
# trigger further from entry, and a leg refused because price is already
# past it must close the position at market instead of retrying.
# Entry 100 with the fixture's bot config: SL 95 (5%), TP 110 (10%).
# ---------------------------------------------------------------------------
def _capture_alerts(monkeypatch):
    titles = []

    async def fake_send_alert(title, message, level="critical"):
        titles.append(title)

    monkeypatch.setattr("execution.oms.order_manager.send_alert", fake_send_alert)
    return titles


async def test_each_bracket_retry_moves_the_trigger_further_from_entry(om, monkeypatch):
    broker = om.broker
    real_place = broker.place_order
    attempts = {"STOP_MARKET": [], "TAKE_PROFIT_MARKET": []}

    async def flaky(*args, **kwargs):
        kind = kwargs.get("order_type")
        if kind in attempts:
            attempts[kind].append(kwargs.get("stop_price"))
            if len(attempts[kind]) < (4 if kind == "STOP_MARKET" else 3):
                raise ExecutionError("simulated timeout")
        return await real_place(*args, **kwargs)

    monkeypatch.setattr(broker, "place_order", flaky)
    await _open_test_position(om, broker)

    # 1.0x, 1.5x, 2.0x, 2.5x the original distance -- never tighter.
    assert attempts["STOP_MARKET"] == pytest.approx([95.0, 92.5, 90.0, 87.5])
    assert attempts["TAKE_PROFIT_MARKET"] == pytest.approx([110.0, 115.0, 120.0])


async def test_crossed_stop_loss_closes_the_position_at_market(om, db_session, monkeypatch):
    broker = om.broker
    real_place = broker.place_order
    sl_attempts = []
    titles = _capture_alerts(monkeypatch)

    async def crossed_stop(*args, **kwargs):
        if kwargs.get("order_type") == OrderType.STOP_MARKET.value:
            sl_attempts.append(kwargs.get("stop_price"))
            raise OrderWouldTriggerImmediatelyError('API HTTP Error: {"code":-2021,"msg":"Order would immediately trigger."}')
        return await real_place(*args, **kwargs)

    monkeypatch.setattr(broker, "place_order", crossed_stop)
    await om.submit_entry(_entry("BTCUSDT"))
    await _drain(broker)
    await asyncio.sleep(0.1)
    await _drain(broker)

    assert sl_attempts == [95.0], "a crossed stop must not be retried at a wider level"
    assert om.position_store.get(999, "BTCUSDT") is None, "the position should be closed at market"
    orders = {o.leg: o for o in await TradingRepository(db_session).get_recent_orders(limit=20) if o.bot_id == 999}
    assert orders["SL"].status == OrderStatus.REJECTED
    assert orders["STOP_LOSS"].order_type == OrderType.MARKET and orders["STOP_LOSS"].status == OrderStatus.FILLED
    assert "TP" not in orders, "no take-profit is armed for a position that is being closed"
    assert "Position closed: stop-loss already crossed" in titles
    assert "Position Missing Stop-Loss/Take-Profit" not in titles


async def test_guard_closes_a_position_whose_missing_take_profit_is_already_crossed(om, db_session, monkeypatch):
    broker = om.broker
    snap = await _open_test_position(om, broker)
    tp_id = f"NXS_EXIT_{snap.id}_TP"
    broker.resting_orders.pop(tp_id, None)
    await TradingRepository(db_session).update_order(tp_id, status=OrderStatus.CANCELED)
    titles = _capture_alerts(monkeypatch)
    real_place = broker.place_order

    async def crossed_target(*args, **kwargs):
        if kwargs.get("order_type") == OrderType.TAKE_PROFIT_MARKET.value:
            raise OrderWouldTriggerImmediatelyError('API HTTP Error: {"code":-2021}')
        return await real_place(*args, **kwargs)

    monkeypatch.setattr(broker, "place_order", crossed_target)
    await om.guard_naked_positions()
    await _drain(broker)
    await asyncio.sleep(0.1)

    assert om.position_store.get(999, "BTCUSDT") is None
    assert "Position closed: take-profit already crossed" in titles


# ---------------------------------------------------------------------------
# Refused and unconfirmed SL/TP edits (Batch 8, M3 in the 2026-09-29 audit).
# Entry 100, TP 110 from the fixture's bot config.
# ---------------------------------------------------------------------------
async def _position_row(db_session, position_id):
    db_session.expire_all()
    return await db_session.get(Position, position_id)


async def test_a_refused_take_profit_edit_is_recorded_once_not_retried(om, db_session, monkeypatch):
    broker = om.broker
    snap = await _open_test_position(om, broker)
    old_tp_id = f"NXS_EXIT_{snap.id}_TP"
    repo = TradingRepository(db_session)
    await repo.request_take_profit_update(snap.id, new_price=99.0)   # already below the market for a long
    # With the price known, the engine refuses this itself before sending
    # (tests/test_exit_price_check.py); without it, Binance's own -2021
    # refusal is what stops a crossed trigger -- the path tested here.
    om.mark_prices.pop("BTCUSDT")
    real_place = broker.place_order
    tp_attempts = []

    async def refuse_tp(*args, **kwargs):
        if kwargs.get("order_type") == OrderType.TAKE_PROFIT_MARKET.value:
            tp_attempts.append(kwargs.get("stop_price"))
            raise OrderWouldTriggerImmediatelyError('API HTTP Error: {"code":-2021,"msg":"Order would immediately trigger."}')
        return await real_place(*args, **kwargs)

    monkeypatch.setattr(broker, "place_order", refuse_tp)
    for _ in range(3):   # three engine poll cycles
        for position_id, price in await TradingRepository(db_session).list_take_profit_update_requests():
            await om.update_take_profit(position_id, price)

    assert tp_attempts == [99.0], "a refused edit must not be resent every poll"
    assert old_tp_id in broker.resting_orders, "the existing take-profit stays in place"
    position = await _position_row(db_session, snap.id)
    assert position.pending_take_profit_price is None
    assert position.take_profit_price == pytest.approx(110.0)
    error = position.exit_edit_errors["TP"]
    assert error["message"] == "Price is already past this level." and error["code"] == -2021 and error["price"] == 99.0

    # Asking again clears the notice and gets a fresh attempt.
    await repo.request_take_profit_update(snap.id, new_price=112.0)
    position = await _position_row(db_session, snap.id)
    assert "TP" not in (position.exit_edit_errors or {})


async def test_an_unconfirmed_edit_is_finished_once_reconciliation_confirms_it(om, db_session, monkeypatch):
    broker = om.broker
    snap = await _open_test_position(om, broker)
    old_tp_id = f"NXS_EXIT_{snap.id}_TP"
    repo = TradingRepository(db_session)
    await repo.request_take_profit_update(snap.id, new_price=115.0)
    real_place = broker.place_order
    tp_attempts = []

    async def timeout_tp(*args, **kwargs):
        if kwargs.get("order_type") == OrderType.TAKE_PROFIT_MARKET.value:
            tp_attempts.append(kwargs.get("client_order_id"))
            raise ExecutionError("simulated timeout: outcome unknown")
        return await real_place(*args, **kwargs)

    monkeypatch.setattr(broker, "place_order", timeout_tp)
    await om.update_take_profit(snap.id, 115.0)
    await om.update_take_profit(snap.id, 115.0)   # next poll: must wait, not resend or give up

    assert tp_attempts == [f"{old_tp_id}_R2"]
    position = await _position_row(db_session, snap.id)
    assert position.pending_take_profit_price == pytest.approx(115.0), "the request stays until the outcome is known"
    assert old_tp_id in broker.resting_orders

    # Reconciliation finds the attempt resting on the exchange after all.
    await repo.update_order(f"{old_tp_id}_R2", status=OrderStatus.NEW)
    monkeypatch.setattr(broker, "place_order", real_place)
    await om.update_take_profit(snap.id, 115.0)
    await _drain(broker)

    position = await _position_row(db_session, snap.id)
    assert position.take_profit_price == pytest.approx(115.0)
    assert position.pending_take_profit_price is None
    assert old_tp_id not in broker.resting_orders, "the old take-profit is cancelled once the new one is confirmed"
    old = await repo.get_order_by_client_id(old_tp_id)
    assert old.status == OrderStatus.CANCELED


async def test_an_unconfirmed_edit_that_never_reached_the_exchange_is_retried(om, db_session, monkeypatch):
    broker = om.broker
    snap = await _open_test_position(om, broker)
    old_tp_id = f"NXS_EXIT_{snap.id}_TP"
    repo = TradingRepository(db_session)
    await repo.request_take_profit_update(snap.id, new_price=115.0)
    real_place = broker.place_order
    calls = {"n": 0}

    async def timeout_once(*args, **kwargs):
        if kwargs.get("order_type") == OrderType.TAKE_PROFIT_MARKET.value:
            calls["n"] += 1
            if calls["n"] == 1:
                raise ExecutionError("simulated timeout: outcome unknown")
        return await real_place(*args, **kwargs)

    monkeypatch.setattr(broker, "place_order", timeout_once)
    await om.update_take_profit(snap.id, 115.0)
    await repo.update_order(f"{old_tp_id}_R2", status=OrderStatus.EXPIRED)   # reconciliation: never arrived
    await om.update_take_profit(snap.id, 115.0)
    await _drain(broker)

    assert calls["n"] == 2
    assert f"{old_tp_id}_R3" in broker.resting_orders
    position = await _position_row(db_session, snap.id)
    assert position.take_profit_price == pytest.approx(115.0) and position.pending_take_profit_price is None



async def test_a_filled_row_the_broker_shows_resting_is_left_for_the_alert(om, db_session):
    """#13 in SAFETY_AUDIT_2026-10-02_REVISED.md: the untracked-order repair
    reopens only a row marked EXPIRED or CANCELED -- never overwrites FILLED."""
    snap = await _open_position_for_repair(om)
    repo = TradingRepository(db_session)
    tp_id = f"NXS_EXIT_{snap.id}_TP"
    await repo.update_order(tp_id, status=OrderStatus.FILLED)
    assert await om._repair_untracked_exit_order({"clientOrderId": tp_id, "symbol": "BTCUSDT"}) is False
    db_session.expire_all()
    assert (await repo.get_order_by_client_id(tp_id)).status == OrderStatus.FILLED
