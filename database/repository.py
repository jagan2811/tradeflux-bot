from datetime import date, timedelta
from typing import List, Optional, Sequence

from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.future import select
from sqlalchemy import update as sa_update, text, or_, and_, literal_column

from database.models.market import Candlestick
from database.models.execution import OrderExecution
from database.models.position import Position
from database.models.watchlist import WatchlistSymbol
from database.models.note import Note
from database.models.goal_board import GoalBoardDay
from database.models.bot import Bot
from database.models.live_price import LivePrice
from database.models.daily_equity import DailyEquitySnapshot
from core.models.events import CandleEvent
from core.models.enums import OrderStatus, OrderType, PositionStatus
from core.logging import setup_logger
from core.time_utils import trading_day, utcnow, utcfromtimestamp
from core.exceptions import EquityUnavailableError

_DEFAULT_BOT_CONFIG = {
    "investment_amount": 10000.0,
    "grid_lower": 25000.0,
    "grid_upper": 45000.0,
    "grids": 20,
    "stop_loss_pct": 5.0,
    "take_profit_pct": 10.0,
    "leverage": 5.0,
    "max_hold_minutes": None,
    "trailing_stop_enabled": False,
    "trailing_stop_activation_pct": 1.0,
    "trailing_stop_distance_pct": 0.5,
}

logger = setup_logger("DatabaseRepository")



def _without_edit_error(leg: str):
    """SQL for positions.exit_edit_errors with `leg`'s entry removed (TP or SL)."""
    if leg not in ("TP", "SL"):
        raise ValueError(f"Unknown leg {leg!r}")
    return literal_column(f"COALESCE(exit_edit_errors, '{{}}'::jsonb) - '{leg}'")

class TradingRepository:
    """
    Data Access Object for encapsulating database CRUD operations.

    Every method takes the session it should use rather than holding one
    bound at construction time — callers open a short-lived
    `async with AsyncSessionLocal() as session:` block per unit of work
    (see database/connection.py) so a single long-lived session is never
    shared across concurrent asyncio tasks.
    """

    def __init__(self, session: AsyncSession):
        self.session = session

    # ------------------------------------------------------------------
    # Market data
    # ------------------------------------------------------------------
    async def save_candle(self, event: CandleEvent) -> Candlestick:
        candle = Candlestick(
            symbol=event.symbol,
            timestamp=event.timestamp,
            interval=event.interval,
            open=event.open,
            high=event.high,
            low=event.low,
            close=event.close,
            volume=event.volume,
            is_closed=event.is_closed,
        )
        self.session.add(candle)
        await self.session.commit()
        return candle

    # ------------------------------------------------------------------
    # Orders
    # ------------------------------------------------------------------
    async def create_pending_order(self, order_data: dict) -> OrderExecution:
        """
        Writes the order *intent* to the DB before the broker is ever
        called (status=PENDING_NEW). This is the write-ahead step that
        makes a crash between "we decided to trade" and "the broker
        confirmed it" recoverable: on restart, any PENDING_NEW row is a
        candidate for reconciliation instead of vanishing silently.
        """
        order = OrderExecution(**order_data)
        self.session.add(order)
        await self.session.commit()
        await self.session.refresh(order)
        return order

    async def get_order_by_client_id(self, client_order_id: str) -> Optional[OrderExecution]:
        result = await self.session.execute(
            select(OrderExecution).where(OrderExecution.client_order_id == client_order_id)
        )
        return result.scalar_one_or_none()

    async def update_order(self, client_order_id: str, commit: bool = True, **fields) -> None:
        """commit=False leaves the change in the session's open transaction, so
        a caller can commit it together with a position change (see
        OrderManager._apply_execution_report)."""
        fields["updated_at"] = utcnow()
        await self.session.execute(
            sa_update(OrderExecution)
            .where(OrderExecution.client_order_id == client_order_id)
            .values(**fields)
        )
        if commit:
            await self.session.commit()

    async def get_open_orders(self, symbol: Optional[str] = None) -> List[OrderExecution]:
        query = select(OrderExecution).where(
            OrderExecution.status.in_(
                [OrderStatus.PENDING_NEW, OrderStatus.NEW, OrderStatus.PARTIALLY_FILLED]
            )
        )
        if symbol:
            query = query.where(OrderExecution.symbol == symbol)

        result = await self.session.execute(query)
        return list(result.scalars().all())

    async def list_unresolved_entry_orders(self) -> List[OrderExecution]:
        """Entry orders (no position yet) whose outcome isn't known: still
        PENDING_NEW, NEW or PARTIALLY_FILLED."""
        result = await self.session.execute(
            select(OrderExecution).where(
                OrderExecution.position_id.is_(None),
                or_(OrderExecution.leg.is_(None), OrderExecution.leg == "ENTRY"),
                OrderExecution.status.in_([OrderStatus.PENDING_NEW, OrderStatus.NEW, OrderStatus.PARTIALLY_FILLED]),
            )
        )
        return list(result.scalars().all())

    async def list_working_entries_with_position(self) -> List[OrderExecution]:
        """Limit entries that opened their position at a first fill and are
        still working (NEW or PARTIALLY_FILLED) -- see OrderManager.
        _grow_entry_position."""
        result = await self.session.execute(
            select(OrderExecution).where(
                OrderExecution.position_id.is_not(None),
                OrderExecution.leg == "ENTRY",
                OrderExecution.status.in_([OrderStatus.NEW, OrderStatus.PARTIALLY_FILLED]),
            )
        )
        return list(result.scalars().all())

    async def get_stale_orders(self, older_than_seconds: float) -> List[OrderExecution]:
        """
        Orders that look abandoned: still PENDING_NEW (no broker ack at
        all, regardless of type) past the timeout, or a MARKET order still
        NEW past the timeout (a market order should fill within seconds).

        A LIMIT/STOP_MARKET/TAKE_PROFIT_MARKET order that reached NEW is
        *supposed* to sit there indefinitely until its trigger price is
        hit — that's it working correctly, not staleness. Previously this
        flagged ANY PENDING_NEW/NEW order purely by age regardless of
        type, so a legitimately resting conditional order (e.g. a
        dashboard "Limit Close Position" waiting hours for its price) got
        re-checked against the broker every reconciliation cycle forever
        and tripped monitor_loop's "reconciliation may be hung" false
        alarm after just 2 minutes, even though nothing was wrong.
        """
        cutoff = utcnow() - timedelta(seconds=older_than_seconds)
        result = await self.session.execute(
            select(OrderExecution).where(
                OrderExecution.created_at < cutoff,
                or_(
                    OrderExecution.status == OrderStatus.PENDING_NEW,
                    and_(OrderExecution.status == OrderStatus.NEW, OrderExecution.order_type == OrderType.MARKET),
                ),
            )
        )
        return list(result.scalars().all())

    async def get_orders_needing_reconciliation(
        self, older_than_seconds: float, recheck_interval_seconds: Optional[float] = None,
    ) -> List[OrderExecution]:
        """
        Every order that's still non-terminal per our own records
        (PENDING_NEW, NEW, or PARTIALLY_FILLED), regardless of type --
        unlike get_stale_orders(), this INCLUDES a legitimately-resting
        LIMIT/STOP_MARKET/TAKE_PROFIT_MARKET bracket, because a resting
        order can reach a real terminal status on the exchange (filled,
        canceled) without us ever hearing about it -- e.g. a dropped
        user-data-stream connection or a process restart between the fill
        and the moment the stream reconnects and replays it. Confirmed
        live: a position's take-profit order filled for real on Binance
        while the WS execution report was missed, leaving the position
        stuck OPEN in the DB indefinitely (its Market Close button then
        uselessly retried against a position that no longer existed).

        Used by OrderManager.resolve_stale_orders() for periodic broker
        re-verification -- NOT by get_stale_orders(), which stays narrow
        on purpose: it feeds monitor_loop's "reconciliation may be hung"
        alarm, and a bracket resting for hours is not itself alarming.

        When `recheck_interval_seconds` is given, an order already
        positively confirmed resting (last_checked_at set -- see
        OrderManager.resolve_stale_orders) is excluded until that long
        has passed since its last confirmation. An order that's never
        been confirmed (last_checked_at is NULL -- fresh, or mid a
        miss-streak that hasn't yet resolved) is always included,
        regardless of this interval, so genuine ambiguity still gets
        resolved promptly. Omitting this parameter (None) reconciles
        every eligible order unconditionally, as before.
        """
        cutoff = utcnow() - timedelta(seconds=older_than_seconds)
        conditions = [
            OrderExecution.created_at < cutoff,
            OrderExecution.status.in_(
                [OrderStatus.PENDING_NEW, OrderStatus.NEW, OrderStatus.PARTIALLY_FILLED]
            ),
        ]
        if recheck_interval_seconds is not None:
            recheck_cutoff = utcnow() - timedelta(seconds=recheck_interval_seconds)
            conditions.append(
                or_(
                    OrderExecution.last_checked_at.is_(None),
                    OrderExecution.last_checked_at < recheck_cutoff,
                )
            )
        result = await self.session.execute(select(OrderExecution).where(*conditions))
        return list(result.scalars().all())

    async def get_recent_orders(self, limit: int = 50) -> Sequence[OrderExecution]:
        result = await self.session.execute(
            select(OrderExecution).order_by(OrderExecution.created_at.desc()).limit(limit)
        )
        return result.scalars().all()

    # ------------------------------------------------------------------
    # Positions
    # ------------------------------------------------------------------
    async def get_open_position(self, bot_id: int, symbol: str) -> Optional[Position]:
        result = await self.session.execute(
            select(Position).where(
                Position.bot_id == bot_id,
                Position.symbol == symbol,
                Position.status == PositionStatus.OPEN,
            )
        )
        return result.scalar_one_or_none()

    async def list_open_positions(self, bot_id: Optional[int] = None) -> List[Position]:
        query = select(Position).where(Position.status == PositionStatus.OPEN)
        if bot_id is not None:
            query = query.where(Position.bot_id == bot_id)
        result = await self.session.execute(query)
        return list(result.scalars().all())

    async def request_position_close(self, position_id: int, limit_price: Optional[float] = None) -> bool:
        """
        Marks an open position for a manual close — the trading engine's
        _poll_manual_close_requests picks this up within a few seconds and
        actually flattens it. limit_price=None means an immediate market
        close; a value means a reduce-only LIMIT order resting at that
        price instead. Returns False if no OPEN position with this id
        exists (already closed, or bad id).
        """
        result = await self.session.execute(
            sa_update(Position)
            .where(Position.id == position_id, Position.status == PositionStatus.OPEN)
            .values(close_requested=True, close_limit_price=limit_price)
        )
        await self.session.commit()
        return result.rowcount > 0

    async def list_close_requested_positions(self) -> List[tuple]:
        """Returns (position_id, close_limit_price) for every OPEN position flagged for a manual close."""
        result = await self.session.execute(
            select(Position.id, Position.close_limit_price)
            .where(Position.status == PositionStatus.OPEN, Position.close_requested.is_(True))
        )
        return [(row[0], row[1]) for row in result.all()]

    async def request_take_profit_update(self, position_id: int, new_price: float) -> bool:
        """
        Flags an open position's take-profit price for replacement — the
        trading engine's _poll_take_profit_update_requests picks this up
        within a few seconds and cancels/replaces the resting
        TAKE_PROFIT_MARKET order (see OrderManager.update_take_profit).
        Returns False if no OPEN position with this id exists.
        """
        result = await self.session.execute(
            sa_update(Position)
            .where(Position.id == position_id, Position.status == PositionStatus.OPEN)
            .values(pending_take_profit_price=new_price, exit_edit_errors=_without_edit_error("TP"))
        )
        await self.session.commit()
        return result.rowcount > 0

    async def list_take_profit_update_requests(self) -> List[tuple]:
        """Returns (position_id, pending_take_profit_price) for every OPEN position with a pending TP edit."""
        result = await self.session.execute(
            select(Position.id, Position.pending_take_profit_price)
            .where(Position.status == PositionStatus.OPEN, Position.pending_take_profit_price.is_not(None))
        )
        return [(row[0], row[1]) for row in result.all()]

    async def request_stop_loss_update(self, position_id: int, new_price: float) -> bool:
        """
        Flags an open position's stop-loss price for replacement — the
        trading engine's _poll_stop_loss_update_requests picks this up
        within a few seconds and cancels/replaces the resting
        STOP_MARKET order (see OrderManager.update_stop_loss).
        Returns False if no OPEN position with this id exists.
        """
        result = await self.session.execute(
            sa_update(Position)
            .where(Position.id == position_id, Position.status == PositionStatus.OPEN)
            .values(pending_stop_loss_price=new_price, exit_edit_errors=_without_edit_error("SL"))
        )
        await self.session.commit()
        return result.rowcount > 0

    async def dismiss_exit_edit_error(self, position_id: int, leg: str) -> bool:
        """Removes a leg's refused-edit notice (the dashboard's Dismiss)."""
        result = await self.session.execute(
            sa_update(Position).where(Position.id == position_id).values(exit_edit_errors=_without_edit_error(leg))
        )
        await self.session.commit()
        return result.rowcount > 0

    async def list_stop_loss_update_requests(self) -> List[tuple]:
        """Returns (position_id, pending_stop_loss_price) for every OPEN position with a pending SL edit."""
        result = await self.session.execute(
            select(Position.id, Position.pending_stop_loss_price)
            .where(Position.status == PositionStatus.OPEN, Position.pending_stop_loss_price.is_not(None))
        )
        return [(row[0], row[1]) for row in result.all()]

    async def create_position(self, position_data: dict, commit: bool = True) -> Position:
        """commit=False flushes (so the new id is known) without committing."""
        position = Position(**position_data)
        self.session.add(position)
        if not commit:
            await self.session.flush()
            return position
        await self.session.commit()
        await self.session.refresh(position)
        return position

    async def update_position(self, position_id: int, commit: bool = True, **fields) -> None:
        fields["updated_at"] = utcnow()
        await self.session.execute(
            sa_update(Position).where(Position.id == position_id).values(**fields)
        )
        if commit:
            await self.session.commit()

    async def close_position(self, position_id: int, realized_pnl_delta: float, closed_at=None, commit: bool = True) -> None:
        """`closed_at` defaults to now; pass the real fill time when booking
        a close after the fact (OrderManager.recover_closed_position)."""
        position = await self.session.get(Position, position_id)
        if position is None:
            return
        position.realized_pnl += realized_pnl_delta
        position.status = PositionStatus.CLOSED
        position.closed_at = closed_at or utcnow()
        position.updated_at = utcnow()
        if commit:
            await self.session.commit()
        else:
            await self.session.flush()

    async def get_realized_pnl_summary(self) -> float:
        """Sum of realized PnL across every closed (and open, mark-agnostic) position."""
        result = await self.session.execute(select(Position))
        positions = result.scalars().all()
        return sum(p.realized_pnl for p in positions)

    # Exit orders (TP/SL brackets, manual and kill-switch closes) all use the
    # NXS_EXIT_{position_id}_* client id family (see OrderIdempotencyManager).
    EXIT_ORDER_ID_LIKE = r"NXS\_EXIT\_%"

    async def get_entry_commission(self) -> float:
        """
        Commission paid on every order EXCEPT exits. An exit fill's fee is
        already deducted from the realized_pnl it books onto its position
        (OrderManager._book_exit_fill / _book_exit_partial_fill), so
        subtracting it again from the ledger -- as get_current_equity did
        when it used the total of every order's commission -- charged each
        take-profit/stop-loss fee twice.
        """
        result = await self.session.execute(
            text("SELECT COALESCE(SUM(commission_paid), 0) FROM order_executions WHERE client_order_id NOT LIKE :exit_like"),
            {"exit_like": self.EXIT_ORDER_ID_LIKE},
        )
        return float(result.scalar() or 0.0)

    # ------------------------------------------------------------------
    # Funding fees (real Binance income events -- see
    # database/models/funding_fee.py and TradingEngine._poll_funding_fees)
    # ------------------------------------------------------------------
    async def get_total_funding_fees(self) -> float:
        """
        Net funding fees paid/received, signed exactly as Binance's own
        income records report them (negative = paid, positive =
        received) -- see get_current_equity, which adds this directly
        with no sign flip needed.
        """
        result = await self.session.execute(text("SELECT COALESCE(SUM(income), 0) FROM funding_fee_events"))
        return float(result.scalar() or 0.0)

    async def get_latest_funding_event_time(self):
        """
        The most recent funding event already recorded, or None if the
        table is empty -- _poll_funding_fees's watermark for where to
        resume polling GET /fapi/v1/income from, so a restart doesn't
        re-fetch the account's entire funding history every time.
        """
        result = await self.session.execute(text("SELECT MAX(income_time) FROM funding_fee_events"))
        return result.scalar()

    LEDGER_RESET_KEY = "ledger_reset_at"  # system_settings: epoch seconds of the last Reset Account wipe

    async def get_funding_poll_start(self):
        """
        Where _poll_funding_fees should resume from: the newest recorded
        funding event, but never earlier than the last Reset Account wipe.
        Without that floor, the poll right after a wipe (empty table, no
        watermark) re-imported the whole funding history -- confirmed live:
        365 charges back to Sep 20 from before the reset, -$4.39, landed in
        the fresh account's ledger.
        """
        latest = await self.get_latest_funding_event_time()
        reset_epoch = (await self.session.execute(
            text("SELECT value FROM system_settings WHERE key = :k"), {"k": self.LEDGER_RESET_KEY}
        )).scalar()
        reset_at = utcfromtimestamp(float(reset_epoch)) if reset_epoch else None
        candidates = [t for t in (latest, reset_at) if t is not None]
        return max(candidates) if candidates else None

    async def record_funding_fee_events(self, events: list) -> int:
        """
        Idempotently persists funding-fee events from Binance's income
        history (BrokerClient.get_funding_fee_history's raw dicts, each
        carrying "tranId"/"symbol"/"income"/"time"). Keyed by Binance's
        own transaction id via ON CONFLICT DO NOTHING, so polling an
        overlapping time window (the watermark is inclusive by design,
        to never risk skipping an event) never double-counts an already-
        recorded one. Returns how many rows were newly inserted.
        """
        if not events:
            return 0
        from sqlalchemy.dialects.postgresql import insert as pg_insert
        from database.models.funding_fee import FundingFeeEvent

        rows = [
            {
                "id": int(e["tranId"]),
                "symbol": e.get("symbol") or "",
                "income": float(e["income"]),
                "income_time": utcfromtimestamp(int(e["time"]) / 1000.0),
            }
            for e in events
        ]
        stmt = pg_insert(FundingFeeEvent).values(rows).on_conflict_do_nothing(index_elements=["id"])
        result = await self.session.execute(stmt)
        await self.session.commit()
        return result.rowcount or 0

    async def get_latest_price(self, symbol: str) -> Optional[float]:
        result = await self.session.execute(
            select(Candlestick.close)
            .where(Candlestick.symbol == symbol)
            .order_by(Candlestick.timestamp.desc())
            .limit(1)
        )
        row = result.first()
        return float(row[0]) if row else None

    async def update_live_price(self, symbol: str, price: float) -> None:
        """Upserts this symbol's latest WS tick price -- one row per symbol,
        overwritten on every update. See LivePrice's docstring."""
        await self.session.execute(text("""
            INSERT INTO live_prices (symbol, price, updated_at)
            VALUES (:symbol, :price, NOW())
            ON CONFLICT (symbol) DO UPDATE SET price = EXCLUDED.price, updated_at = EXCLUDED.updated_at
        """), {"symbol": symbol, "price": price})

    async def get_live_price(self, symbol: str, max_age_seconds: float = 60.0) -> Optional[float]:
        """
        Latest live tick price, or None if there isn't one yet or it's
        older than max_age_seconds (e.g. a thin/illiquid symbol that
        hasn't ticked in a while) -- callers should fall back to
        get_latest_price (candle close) in that case rather than trust a
        stale "live" price that's actually staler than a fresh candle.
        """
        result = await self.session.execute(
            select(LivePrice.price, LivePrice.updated_at).where(LivePrice.symbol == symbol)
        )
        row = result.first()
        if row is None:
            return None
        price, updated_at = row
        if (utcnow() - updated_at).total_seconds() > max_age_seconds:
            return None
        return float(price)

    async def get_market_data_age_seconds(self) -> Optional[float]:
        """
        Seconds since the freshest symbol's last WS tick was persisted
        (see update_live_price, called on every tick, throttled) -- the
        dashboard's market-data staleness badge (/api/health's
        market_data_age_seconds) uses this to show when the market-data
        WebSocket has actually gone quiet, rather than that only being
        visible in the trading engine's own logs. None means no tick has
        ever been recorded yet (a fresh DB, or the engine has never
        started) -- distinct from "very stale", which is a real number.
        """
        result = await self.session.execute(text("SELECT MAX(updated_at) FROM live_prices"))
        latest = result.scalar()
        if latest is None:
            return None
        return (utcnow() - latest).total_seconds()

    async def get_current_equity(self, initial_balance: float, use_live_prices: bool = False) -> float:
        """
        Single source of truth for "what is the account worth right now":
        starting balance + realized PnL (already net of exit fees) - entry
        commission + net funding fees + unrealized PnL on open positions. Used by both the
        drawdown kill switch (apps/worker/monitor_loop.py) and the
        dashboard's portfolio summary -- they can report slightly
        different numbers now, by design: use_live_prices=True marks
        against the latest WS tick (falling back to the last candle close
        if there isn't a fresh one), which the drawdown check needs since
        crypto can move meaningfully within a single 1-minute candle; the
        dashboard summary stays on plain candle closes, which is fresh
        enough for display and keeps that number's trend continuous
        rather than jumpy tick-to-tick.

        Funding fees (get_total_funding_fees) are always zero in paper
        mode (nothing ever populates funding_fee_events there -- see
        BrokerClient.get_funding_fee_history's paper-mode default), and
        in live mode this is STILL only the fallback path -- get_risk_equity
        prefers the broker's own real balance for every capital-protection
        check. Included here anyway so this local ledger is as complete
        as it can be on its own, for whenever it IS the number in use
        (paper mode, or a live-mode fallback when the broker call fails).
        """
        realized = await self.get_realized_pnl_summary()
        commission = await self.get_entry_commission()
        funding = await self.get_total_funding_fees()

        unrealized = 0.0
        for position in await self.list_open_positions():
            price = None
            if use_live_prices:
                price = await self.get_live_price(position.symbol)
            if price is None:
                price = await self.get_latest_price(position.symbol)
            if price is None:
                continue
            side = position.side.value if hasattr(position.side, "value") else position.side
            if side == "LONG":
                unrealized += (price - position.avg_entry_price) * position.size
            else:
                unrealized += (position.avg_entry_price - price) * position.size

        return initial_balance + realized - commission + funding + unrealized

    async def get_risk_equity(self, broker, initial_balance: float, use_live_prices: bool = False) -> float:
        """
        The ONLY equity number a capital-protection check may use: the
        daily-drawdown kill switch (monitor_loop.py), RiskEngine's daily
        baseline (OrderManager._get_daily_equity_baseline), and dynamic
        position sizing (TradingEngine._sync_strategy_configs) all call
        this instead of get_current_equity directly.

        Uses broker.get_real_equity_usd() -- the account's real,
        exchange-confirmed balance -- and falls back to the locally-
        simulated ledger (get_current_equity) only when broker is None or
        has no real balance to report (paper mode, where
        get_real_equity_usd() returns None by design). If the broker call
        FAILS it raises EquityUnavailableError instead of falling back, so
        every capital-protection check fails closed.
        monitor_loop.py passes None for `broker` in paper mode since it
        deliberately holds no live broker connection of its own -- see
        its docstring.

        This distinction matters because get_current_equity alone is NOT
        safe for these callers once TRADING_MODE=live: it's seeded from a
        fixed constant (initial_balance) plus this app's own tracked
        realized PnL and commission, and structurally never sees funding
        fees, manual transfers, or Binance's own cross-asset mark price.
        Confirmed live: it read $10,028 while Binance's real Margin
        Balance was $10,796 -- a gap apps/api/api_server.py's
        /api/portfolio/summary already worked around for the DASHBOARD
        DISPLAY number only. Evaluating a 5% daily-drawdown breach, or
        sizing a position as a percentage of "tradeable capacity",
        against a number that can be off by that much is a real
        capital-protection gap, not just a cosmetic one -- this closes it
        for every caller that actually gates trading, not just what the
        dashboard shows.
        """
        real_equity = None
        if broker is not None:
            try:
                real_equity = await broker.get_real_equity_usd()
            except Exception as e:
                # Fail closed: a live account's risk checks never run on the
                # local ledger's guess. (It used to fall back here, which could
                # also freeze the day's baseline at a wrong value.)
                raise EquityUnavailableError(f"Couldn't read account equity from the broker: {e}") from e
        if real_equity is not None:
            return real_equity
        # No broker, or one with no real balance to report (paper mode).
        return await self.get_current_equity(initial_balance, use_live_prices=use_live_prices)

    async def get_or_create_daily_baseline(self, current_equity: float) -> float:
        """
        Today's frozen starting equity -- the reference point for both the
        drawdown kill switch (monitor_loop.py) and percentage-based risk
        limits (RiskEngine, via OrderManager). Idempotent: whichever
        process checks first each day creates the row with whatever
        current_equity it computed; every later caller that day (from
        either process) gets that same frozen value back, ignoring
        whatever current_equity they passed. Shared here (rather than
        duplicated per-process) so both processes can never disagree on
        when the day rolled over or what today's baseline actually is.
        """
        today = trading_day()
        snapshot = await self.session.get(DailyEquitySnapshot, today)
        if snapshot is None:
            snapshot = DailyEquitySnapshot(trading_day=today, starting_equity=current_equity)
            self.session.add(snapshot)
            await self.session.commit()
            logger.info(f"Recorded new daily equity baseline: ${current_equity:,.2f}")
            return current_equity
        return snapshot.starting_equity

    async def reset_daily_baseline(self, current_equity: float) -> None:
        """
        Overwrites today's baseline -- ONLY for a freshly reset account
        (see apps/api/api_server.py's reset-account wipe and emergency-reset
        endpoints, which call this only while the local ledger is empty).
        Otherwise get_or_create_daily_baseline's first-caller-wins value is
        deliberate: re-basing after a real drawdown would let the kill
        switch's daily limit be spent twice in one day.
        """
        today = trading_day()
        snapshot = await self.session.get(DailyEquitySnapshot, today)
        if snapshot is None:
            self.session.add(DailyEquitySnapshot(trading_day=today, starting_equity=current_equity))
        else:
            snapshot.starting_equity = current_equity
        await self.session.commit()
        logger.info(f"Daily equity baseline reset to ${current_equity:,.2f} for a freshly reset account.")

    # ------------------------------------------------------------------
    # Bot configuration (stop_loss_pct / take_profit_pct / grid band)
    # ------------------------------------------------------------------
    async def get_bot_config(self, bot_id: int) -> dict:
        """
        Returns the saved per-bot config, falling back to sane defaults
        when no row exists yet (matches the defaults already used by
        apps/api/api_server.py's settings endpoint).
        """
        result = await self.session.execute(
            text("SELECT * FROM bot_configs WHERE bot_id = :bot_id"),
            {"bot_id": bot_id},
        )
        row = result.mappings().fetchone()
        if row:
            return dict(row)
        return {"bot_id": bot_id, **_DEFAULT_BOT_CONFIG}

    # ------------------------------------------------------------------
    # Custom ticker watchlist symbols (beyond the built-in list)
    # ------------------------------------------------------------------
    async def list_watchlist_symbols(self) -> List[str]:
        result = await self.session.execute(select(WatchlistSymbol.symbol))
        return [row[0] for row in result.all()]

    async def add_watchlist_symbol(self, symbol: str) -> None:
        existing = await self.session.get(WatchlistSymbol, symbol)
        if existing is not None:
            return
        self.session.add(WatchlistSymbol(symbol=symbol))
        await self.session.commit()

    async def remove_watchlist_symbol(self, symbol: str) -> None:
        existing = await self.session.get(WatchlistSymbol, symbol)
        if existing is not None:
            await self.session.delete(existing)
            await self.session.commit()

    # ------------------------------------------------------------------
    # Notes (free-form ideas/plans, global -- not tied to any bot/position)
    # ------------------------------------------------------------------
    async def list_notes(self) -> List[Note]:
        result = await self.session.execute(select(Note).order_by(Note.updated_at.desc()))
        return list(result.scalars().all())

    async def create_note(self, content: str, title: Optional[str] = None) -> Note:
        note = Note(title=title, content=content)
        self.session.add(note)
        await self.session.commit()
        await self.session.refresh(note)
        return note

    async def update_note(self, note_id: int, content: str, title: Optional[str] = None) -> Optional[Note]:
        note = await self.session.get(Note, note_id)
        if note is None:
            return None
        note.title = title
        note.content = content
        note.updated_at = utcnow()
        await self.session.commit()
        await self.session.refresh(note)
        return note

    async def delete_note(self, note_id: int) -> bool:
        note = await self.session.get(Note, note_id)
        if note is None:
            return False
        await self.session.delete(note)
        await self.session.commit()
        return True

    # ------------------------------------------------------------------
    # Goal Board (150-day compounding profit-target tracker, global --
    # see database/models/goal_board.py)
    # ------------------------------------------------------------------
    async def list_achieved_goal_days(self) -> List[int]:
        result = await self.session.execute(select(GoalBoardDay.day))
        return sorted(row[0] for row in result.all())

    async def mark_goal_day_achieved(self, day: int) -> None:
        existing = await self.session.get(GoalBoardDay, day)
        if existing is not None:
            return
        self.session.add(GoalBoardDay(day=day))
        await self.session.commit()

    async def mark_goal_day_unachieved(self, day: int) -> None:
        existing = await self.session.get(GoalBoardDay, day)
        if existing is None:
            return
        await self.session.delete(existing)
        await self.session.commit()

    # ------------------------------------------------------------------
    # Bots (dashboard-created bot definitions -- see database/models/bot.py)
    # ------------------------------------------------------------------
    async def list_bots(self) -> List[Bot]:
        result = await self.session.execute(select(Bot).order_by(Bot.id))
        return list(result.scalars().all())

    async def get_bot(self, bot_id: int) -> Optional[Bot]:
        return await self.session.get(Bot, bot_id)

    async def get_bot_by_symbol(self, symbol: str) -> Optional[Bot]:
        """
        Binance Futures holds one net position per symbol in one-way mode
        (no positionSide is ever sent -- see execution/brokers), but
        position_store and PerKeyLock key state by (bot_id, symbol), not
        symbol alone. Two bots on the same symbol would each believe they
        own an independent position while actually fighting over the same
        exchange position -- so bot creation must stay one-per-symbol
        regardless of strategy.
        """
        result = await self.session.execute(select(Bot).where(Bot.symbol == symbol))
        return result.scalars().first()

    async def create_bot(
        self, name: str, symbol: str, strategy_id: str,
        icon_str: Optional[str], badge_color: Optional[str],
        strategy_params: Optional[dict],
    ) -> Bot:
        bot = Bot(
            name=name, symbol=symbol, strategy_id=strategy_id,
            icon_str=icon_str, badge_color=badge_color,
            strategy_params=strategy_params,
        )
        self.session.add(bot)
        await self.session.commit()
        await self.session.refresh(bot)
        return bot

    async def has_open_position(self, bot_id: int) -> bool:
        result = await self.session.execute(
            text("SELECT 1 FROM positions WHERE bot_id = :bot_id AND status = 'OPEN' LIMIT 1"),
            {"bot_id": bot_id},
        )
        return result.first() is not None

    async def delete_bot(self, bot_id: int) -> bool:
        """
        Removes the bot's identity/config/status rows. Deliberately leaves
        positions and order_executions untouched -- a deleted bot's trade
        history should stay queryable, not disappear with it.
        """
        bot = await self.session.get(Bot, bot_id)
        if bot is None:
            return False
        await self.session.execute(text("DELETE FROM bot_configs WHERE bot_id = :bot_id"), {"bot_id": bot_id})
        await self.session.execute(text("DELETE FROM bot_status WHERE bot_id = :bot_id"), {"bot_id": bot_id})
        await self.session.delete(bot)
        await self.session.commit()
        return True
