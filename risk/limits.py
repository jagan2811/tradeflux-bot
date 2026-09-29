from core.exceptions import RiskViolationError
from core.logging import setup_logger

logger = setup_logger("RiskLimits")

class RiskEngine:
    """
    Evaluates generated trade signals against hard operational constraints
    before they are passed to the Order Management System.

    Per-order and aggregate notional limits are percentages of tradeable
    capacity (equity_baseline * leverage), not fixed dollar amounts and
    not just equity alone:
      - A fixed cap goes stale as the account grows or shrinks, either
        too tight after growth or too loose after a drawdown.
      - Equity alone ignores leverage entirely, which breaks down for
        small accounts that specifically rely on leverage to reach a
        tradeable size — confirmed live: with $30 equity and no leverage
        factored in, a 10% cap allows only $3 of notional, which is
        already below any real exchange minimum, so no order could ever
        pass. Scaling by leverage restores the actual buying power a
        leveraged account has (e.g. $30 equity * 20x leverage = $600 of
        tradeable capacity), which is the whole point of trading on margin.

    Callers should pass the day's frozen starting equity (not
    continuously-fluctuating live equity) as equity_baseline, so these
    limits stay stable through a trading day instead of shrinking further
    the moment you're already in drawdown — see
    TradingRepository.get_or_create_daily_baseline.

    min_notional is passed per-call rather than fixed at construction,
    since Binance's real MIN_NOTIONAL filter varies by symbol (confirmed
    live: $50 for BTCUSDT, $5 for SOLUSDT/ADAUSDC) — see
    BrokerClient.get_min_notional.
    """
    def __init__(
        self,
        max_notional_per_order_pct: float = 0.10,
        max_daily_drawdown_pct: float = 0.05,
        max_concurrent_positions: int = 4,
        max_aggregate_notional_pct: float = 0.50,
    ):
        self.max_notional_pct = max_notional_per_order_pct
        self.max_drawdown = max_daily_drawdown_pct
        self.max_concurrent_positions = max_concurrent_positions
        self.max_aggregate_notional_pct = max_aggregate_notional_pct

    def validate_order(
        self,
        symbol: str,
        price: float,
        quantity: float,
        equity_baseline: float,
        leverage: float,
        min_notional: float,
    ):
        """
        Validates an individual order request against
        max_notional_pct * (equity_baseline * leverage), and the
        exchange's real per-symbol minimum notional.
        Raises RiskViolationError if the order breaches either bound.
        """
        if price <= 0 or quantity <= 0:
            raise RiskViolationError(f"Invalid order parameters: Price={price}, Qty={quantity}")

        notional = price * quantity
        tradeable_capacity = equity_baseline * leverage
        max_notional = tradeable_capacity * self.max_notional_pct
        if notional > max_notional:
            logger.warning(f"Order rejected: Notional {notional:.2f} > {self.max_notional_pct*100:.0f}% of tradeable capacity {max_notional:.2f}")
            raise RiskViolationError(
                f"Order notional {notional:.2f} exceeds {self.max_notional_pct*100:.0f}% of tradeable capacity "
                f"(${equity_baseline:,.2f} equity x {leverage:.0f}x leverage) = ${max_notional:.2f}"
            )

        if notional < min_notional:
            logger.warning(f"Order rejected: Notional {notional:.2f} < exchange minimum {min_notional} for {symbol}")
            raise RiskViolationError(
                f"Order notional {notional:.2f} is below {symbol}'s exchange minimum of {min_notional} "
                f"— the exchange would reject this itself; check the strategy's position sizing."
            )

        return True

    def validate_portfolio_exposure(
        self,
        open_position_count: int,
        current_aggregate_notional: float,
        new_order_notional: float,
        equity_baseline: float,
        leverage: float,
    ) -> bool:
        """
        Validates a new entry against portfolio-wide (not just per-order)
        constraints: how many positions are already open, and how much
        total notional would be at risk across all of them combined,
        capped at max_aggregate_notional_pct * (equity_baseline * leverage).
        """
        if open_position_count >= self.max_concurrent_positions:
            raise RiskViolationError(
                f"Max concurrent positions reached ({open_position_count}/"
                f"{self.max_concurrent_positions} open or pending); new entry rejected."
            )

        tradeable_capacity = equity_baseline * leverage
        max_aggregate = tradeable_capacity * self.max_aggregate_notional_pct
        projected_total = current_aggregate_notional + new_order_notional
        if projected_total > max_aggregate:
            raise RiskViolationError(
                f"Aggregate notional {projected_total:.2f} would exceed {self.max_aggregate_notional_pct*100:.0f}% "
                f"of tradeable capacity (${equity_baseline:,.2f} x {leverage:.0f}x) = ${max_aggregate:.2f}; new entry rejected."
            )

        return True

    def validate_account_drawdown(self, starting_balance: float, current_equity: float):
        """
        Refuses a new entry once today's loss (from the day's starting
        equity) has reached the daily limit. Checked before every entry by
        the engine itself, so the limit holds even when monitor_loop -- whose
        own check triggers the close-all -- is down or a few seconds behind.
        """
        if starting_balance <= 0:
            return True

        drawdown_pct = (starting_balance - current_equity) / starting_balance
        if drawdown_pct >= self.max_drawdown:
            logger.critical(f"Drawdown {drawdown_pct*100:.2f}% exceeds limit {self.max_drawdown*100:.2f}%")
            raise RiskViolationError(
                f"Today's loss {drawdown_pct * 100:.1f}% has reached your {self.max_drawdown * 100:.0f}% daily limit; "
                f"no new entries until tomorrow."
            )

        return True
