from core.exceptions import RiskViolationError
from core.logging import setup_logger

logger = setup_logger("RiskLimits")

class RiskEngine:
    """
    Evaluates generated trade signals against hard operational constraints
    before they are passed to the Order Management System.

    Per-order and aggregate notional limits are percentages of an
    `equity_baseline` passed in on each call, not fixed dollar amounts --
    a fixed cap goes stale as the account grows or shrinks, either too
    tight after growth or too loose after a drawdown. Callers should pass
    the day's frozen starting equity (not continuously-fluctuating live
    equity) as the baseline, so these limits stay stable through a trading
    day instead of shrinking further the moment you're already in
    drawdown -- see TradingRepository.get_or_create_daily_baseline.
    """
    def __init__(
        self,
        max_notional_per_order_pct: float = 0.10,
        max_daily_drawdown_pct: float = 0.05,
        max_concurrent_positions: int = 4,
        max_aggregate_notional_pct: float = 0.50,
        min_notional_per_order: float = 50.0,
    ):
        self.max_notional_pct = max_notional_per_order_pct
        self.max_drawdown = max_daily_drawdown_pct
        self.max_concurrent_positions = max_concurrent_positions
        self.max_aggregate_notional_pct = max_aggregate_notional_pct
        # Binance Futures rejects any non-reduce-only order below $50
        # notional (error -4164) — confirmed live. This is an exchange
        # constraint, not a risk-sizing choice, so it stays a fixed dollar
        # amount rather than a percentage: a percentage minimum could drift
        # below Binance's actual floor as equity shrinks, and the order
        # would still be rejected by the exchange regardless of what our
        # config says. Previously nothing in this codebase checked a
        # *minimum*, only a maximum, so strategies whose sizing isn't
        # price-aware (e.g. EMACrossStrategy's hardcoded 0.01 units, fine
        # for BTC but ~$1 notional on SOL) would generate an order, have
        # the OMS write it to the DB, and only discover the rejection from
        # the exchange itself — wasting a round trip and leaving a
        # confusing stuck order behind. Checking here fails fast, locally,
        # with a clear reason.
        self.min_notional = min_notional_per_order

    def validate_order(self, symbol: str, price: float, quantity: float, equity_baseline: float):
        """
        Validates an individual order request against max_notional_pct *
        equity_baseline and the fixed exchange minimum.
        Raises RiskViolationError if the order breaches either bound.
        """
        if price <= 0 or quantity <= 0:
            raise RiskViolationError(f"Invalid order parameters: Price={price}, Qty={quantity}")

        notional = price * quantity
        max_notional = equity_baseline * self.max_notional_pct
        if notional > max_notional:
            logger.warning(f"Order rejected: Notional {notional:.2f} > {self.max_notional_pct*100:.0f}% of equity limit {max_notional:.2f}")
            raise RiskViolationError(
                f"Order notional {notional:.2f} exceeds {self.max_notional_pct*100:.0f}% of equity "
                f"(${equity_baseline:,.2f}) = ${max_notional:.2f}"
            )

        if notional < self.min_notional:
            logger.warning(f"Order rejected: Notional {notional:.2f} < exchange minimum {self.min_notional}")
            raise RiskViolationError(
                f"Order notional {notional:.2f} is below the exchange minimum of {self.min_notional} "
                f"— the exchange would reject this itself; check the strategy's position sizing."
            )

        return True

    def validate_portfolio_exposure(
        self,
        open_position_count: int,
        current_aggregate_notional: float,
        new_order_notional: float,
        equity_baseline: float,
    ) -> bool:
        """
        Validates a new entry against portfolio-wide (not just per-order)
        constraints: how many positions are already open, and how much
        total notional would be at risk across all of them combined,
        capped at max_aggregate_notional_pct * equity_baseline.
        """
        if open_position_count >= self.max_concurrent_positions:
            raise RiskViolationError(
                f"Max concurrent positions reached ({open_position_count}/"
                f"{self.max_concurrent_positions}); new entry rejected."
            )

        max_aggregate = equity_baseline * self.max_aggregate_notional_pct
        projected_total = current_aggregate_notional + new_order_notional
        if projected_total > max_aggregate:
            raise RiskViolationError(
                f"Aggregate notional {projected_total:.2f} would exceed {self.max_aggregate_notional_pct*100:.0f}% "
                f"of equity (${equity_baseline:,.2f}) = ${max_aggregate:.2f}; new entry rejected."
            )

        return True

    def validate_account_drawdown(self, starting_balance: float, current_equity: float):
        """Validates that the portfolio has not breached the daily max drawdown limit."""
        if starting_balance <= 0:
            return True

        drawdown_pct = (starting_balance - current_equity) / starting_balance
        if drawdown_pct >= self.max_drawdown:
            logger.critical(f"Drawdown {drawdown_pct*100:.2f}% exceeds limit {self.max_drawdown*100:.2f}%")
            raise RiskViolationError("Max daily drawdown breached.")

        return True
