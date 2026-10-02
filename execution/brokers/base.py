from abc import ABC, abstractmethod
from typing import Any, Awaitable, Callable, Dict, List, Optional

from core.models.events import ExecutionReportEvent

ExecutionReportHandler = Callable[[ExecutionReportEvent], Awaitable[None]]


class BrokerClient(ABC):
    """
    The one interface every broker implementation (paper or live) must
    satisfy so the OMS (execution/oms/order_manager.py) never needs to
    know or care which one it's talking to. This is what makes flipping
    `settings.TRADING_MODE` from "paper" to "live" a configuration change
    instead of a rewrite: PaperBrokerClient and BinanceRestClient both
    speak this exact contract, including delivering fills as
    ExecutionReportEvent objects through the same callback shape.
    """

    def set_execution_report_handler(self, handler: ExecutionReportHandler) -> None:
        """Registers the callback the broker invokes on every fill/cancel/reject."""
        self._execution_report_handler = handler

    def set_resync_handler(self, handler: Callable[[str], Awaitable[None]]) -> None:
        """Registers what to call, with a reason, when fill notifications may
        have been missed (a stream reconnect). A no-op for brokers whose
        fills can't be missed (paper)."""

    async def _emit_execution_report(self, event: ExecutionReportEvent) -> None:
        handler = getattr(self, "_execution_report_handler", None)
        if handler is not None:
            await handler(event)

    async def start(self) -> None:
        """Lifecycle hook: open any persistent connection (e.g. a live user-data-stream)."""
        return None

    async def stop(self) -> None:
        """Lifecycle hook: close any persistent connection."""
        return None

    @abstractmethod
    async def place_order(
        self,
        symbol: str,
        side: str,
        order_type: str,
        quantity: float,
        client_order_id: str,
        price: Optional[float] = None,
        stop_price: Optional[float] = None,
        reduce_only: bool = False,
        oco_group: Optional[str] = None,
    ) -> Dict[str, Any]:
        """
        Routes a new order. Returns the raw exchange-shaped acknowledgement.
        oco_group is a PaperBrokerClient-only simulation detail (cancel the
        sibling bracket leg when one fills) -- Binance has no such concept
        server-side for STOP_MARKET/TAKE_PROFIT_MARKET pairs, so
        LiveBrokerClient accepts and ignores it; the OMS already cancels
        the sibling manually on fill (see OrderManager._book_exit_fill).
        Declared here so every implementation's signature actually matches
        what OrderManager._place_and_track calls with, instead of only
        PaperBrokerClient happening to accept it — confirmed live: this
        mismatch made every bracket order placement on the live broker
        fail with "unexpected keyword argument 'oco_group'", silently
        leaving newly-opened positions with no stop-loss/take-profit on
        the exchange at all.
        """
        raise NotImplementedError

    @abstractmethod
    async def cancel_order(self, symbol: str, client_order_id: str) -> Dict[str, Any]:
        """Cancels a single order by client_order_id."""
        raise NotImplementedError

    @abstractmethod
    async def cancel_all_orders(self, symbol: str) -> List[Dict[str, Any]]:
        """Cancels every open order for a symbol."""
        raise NotImplementedError

    @abstractmethod
    async def get_order(self, symbol: str, client_order_id: str) -> Optional[Dict[str, Any]]:
        """Queries the current state of one order — the ambiguity-resolution primitive."""
        raise NotImplementedError

    @abstractmethod
    async def get_open_orders(self, symbol: Optional[str] = None) -> List[Dict[str, Any]]:
        """Lists all currently open orders, for reconciliation against the DB."""
        raise NotImplementedError

    @abstractmethod
    async def get_positions(self) -> List[Dict[str, Any]]:
        """Lists current broker-side positions, for reconciliation against the DB."""
        raise NotImplementedError

    @abstractmethod
    async def get_account_balance(self) -> Dict[str, Any]:
        """Returns account equity/available balance."""
        raise NotImplementedError

    async def get_real_equity_usd(self) -> Optional[float]:
        """
        The account's real, broker-confirmed total equity in USD, for
        callers that must never trust a locally-simulated number -- the
        daily-drawdown kill switch, RiskEngine's notional caps, and
        dynamic position sizing (see database/repository.py's
        get_risk_equity, which is what actually calls this). Returns None
        here: paper trading has no real exchange balance to report, so
        every caller of get_risk_equity falls back to the locally-tracked
        ledger in that case. LiveBrokerClient overrides this to return
        BinanceRestClient.get_total_margin_balance_usd() -- confirmed
        live to diverge from the local ledger by hundreds of dollars
        (funding fees, manual transfers, and Binance's own cross-asset
        mark price are never reflected in the local ledger), which is
        exactly the number the drawdown check and risk sizing must not
        get wrong.
        """
        return None

    async def get_funding_fee_history(self, start_time_ms: Optional[int] = None) -> List[Dict[str, Any]]:
        """
        Real funding-fee settlements (charged or paid every 8h on any
        open perpetual position) since start_time_ms, for
        apps/worker/trading_engine.py's _poll_funding_fees to persist
        into funding_fee_events -- see that table's own docstring for why
        this matters for equity accuracy. Returns [] here: paper trading
        has no real exchange to charge funding at all. LiveBrokerClient
        overrides this to return BinanceRestClient.get_income_history(...).
        """
        return []

    async def get_account_modes(self):
        """
        (hedge mode on?, {symbol: margin type}) from the exchange, for
        TradingEngine._check_account_modes. None here: the paper broker has
        no account settings to get wrong.
        """
        return None

    async def get_account_trades(self, symbol: str, start_time_ms: int) -> List[Dict[str, Any]]:
        """
        This account's own fills for `symbol` since start_time_ms, oldest
        first, each carrying side, qty, price, commission, time (ms) and
        orderId -- OrderManager.recover_closed_position uses these to book
        a close the OMS never saw (a position the broker reports flat
        while the ledger still has it open). Returns [] here: the paper
        broker settles every fill through the normal execution-report
        path, so there is nothing to recover. LiveBrokerClient overrides
        this with Binance's /fapi/v1/userTrades.
        """
        return []

    async def get_order_trades(self, symbol: str, order_id: str) -> List[Dict[str, Any]]:
        """
        This account's fills for one order, each carrying qty, price and
        commission. OrderManager uses them to recover the fee of a fill it
        settled from the order's status alone (the status carries no fee),
        e.g. a take-profit that filled while the engine was down. Returns
        [] here: paper fills always arrive with their fee.
        """
        return []

    async def get_min_notional(self, symbol: str) -> float:
        """
        The minimum tradable order notional for this symbol. Not abstract:
        paper trading has no real exchange to ask, so it just returns a
        permissive fallback here. LiveBrokerClient overrides this to
        return Binance's real per-symbol MIN_NOTIONAL filter, which varies
        by symbol — confirmed live: $50 for BTCUSDT but $5 for SOLUSDT/
        ADAUSDC, a 10x difference a single hardcoded constant can't capture.
        """
        return 5.0

    async def get_max_quantity(self, symbol: str, order_type: str = "MARKET") -> Optional[float]:
        """
        The largest quantity the exchange accepts in a single order of this
        type, or None for no known limit (paper trading). LiveBrokerClient
        overrides this with Binance's MARKET_LOT_SIZE / LOT_SIZE maxQty.
        """
        return None

    async def set_leverage(self, symbol: str, leverage: int) -> None:
        """
        Applies this symbol's configured leverage on the real exchange.
        Not abstract: paper trading has no real exchange to tell, so this
        is a no-op here. LiveBrokerClient overrides this to actually call
        Binance's leverage-set endpoint — previously nothing did, so the
        dashboard's per-bot leverage setting was purely local and never
        matched what Binance actually used for margin/liquidation.
        """
        return None
