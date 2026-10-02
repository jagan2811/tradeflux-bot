from typing import Mapping, Optional

from core.config.settings import MAX_LEVERAGE
from core.exceptions import ConfigurationError, RiskViolationError
from core.logging import setup_logger

logger = setup_logger("RiskLimits")

# The Risk tab's settings (system_settings key -> (label, lowest, highest)):
# the API refuses a value outside these, and the engine refuses entries while
# one is missing or outside them -- it used to fall back to .env defaults
# looser than the dashboard allows (MAX_AGGREGATE_NOTIONAL_PCT=0.50, 10x
# equity in notional; #7 in SAFETY_AUDIT_2026-10-02_REVISED.md).
RISK_SETTING_BOUNDS = {
    "max_concurrent_positions": ("Max concurrent trades", 1, 100),
    "max_aggregate_notional_pct": ("Max margin utilization", 0.01, 0.30),
    "max_daily_drawdown_pct": ("Daily loss limit", 0.01, 0.30),
}

# MAX_NOTIONAL_PER_ORDER_PCT is set in .env only (x the 20x reference
# leverage: 0.10 = one order up to 2x equity in notional).
MAX_NOTIONAL_PER_ORDER_PCT_BOUNDS = (0.001, 0.10)


def risk_settings_problem(values: Mapping[str, object]) -> Optional[str]:
    """Why the Risk tab's saved settings (system_settings key -> value) can't
    be traded on -- one missing, unreadable or out of range -- or None."""
    problems = []
    for key, (label, lowest, highest) in RISK_SETTING_BOUNDS.items():
        raw = values.get(key)
        try:
            value = float(raw) if raw is not None else None
        except (TypeError, ValueError):
            value = None
        if value is None:
            problems.append(f"{label} isn't set")
        elif not lowest <= value <= highest:          # also false for NaN
            problems.append(f"{label} is {value:g}, outside {lowest:g}-{highest:g}")
    if not problems:
        return None
    return f"Risk settings need saving on the Risk tab ({'; '.join(problems)}). New entries are blocked until then."


MAX_RISK_PER_TRADE_PCT_BOUNDS = (0.0005, 0.02)


def check_risk_per_trade_limit(value: float) -> None:
    """Refuses to start on a MAX_RISK_PER_TRADE_PCT outside its bounds."""
    lowest, highest = MAX_RISK_PER_TRADE_PCT_BOUNDS
    if not lowest <= value <= highest:
        raise ConfigurationError(
            f"MAX_RISK_PER_TRADE_PCT={value:g} in .env is outside {lowest:g}-{highest:g} "
            f"(the share of equity one trade may lose at its stop-loss)."
        )


def check_per_order_limit(value: float) -> None:
    """Refuses to start on a MAX_NOTIONAL_PER_ORDER_PCT outside its bounds."""
    lowest, highest = MAX_NOTIONAL_PER_ORDER_PCT_BOUNDS
    if not lowest <= value <= highest:
        raise ConfigurationError(
            f"MAX_NOTIONAL_PER_ORDER_PCT={value:g} in .env is outside {lowest:g}-{highest:g} "
            f"(x{MAX_LEVERAGE} reference leverage = up to {highest * MAX_LEVERAGE:g}x equity per order)."
        )

class RiskEngine:
    """
    Evaluates generated trade signals against hard operational constraints
    before they are passed to the Order Management System.

    Per-order and aggregate notional caps are percentages of
    equity_baseline * reference_leverage -- the day's frozen starting
    equity scaled by one FIXED leverage (settings.MAX_LEVERAGE, 20x), not
    the leverage of whichever bot sent the signal:
      - A fixed dollar cap goes stale as the account grows or shrinks.
      - Equity alone (no leverage at all) is too tight for a small
        leveraged account to trade at all -- confirmed live: $30 equity x
        10% = $3, below any exchange minimum.
      - Each bot's own leverage (how this used to work) made the caps grow
        whenever a bot's leverage was raised, and gave a 5x and a 20x bot
        different caps for the same account.
    With every bot at 20x the numbers are unchanged: 5% x 20 = one order up
    to 100% of equity, and the Risk tab's 10% "Max Margin Utilization" x 20
    = all positions together up to 200% of equity.

    Callers pass the day's frozen starting equity (not live equity) as
    equity_baseline, so these limits stay stable through a trading day
    instead of shrinking further the moment you're in drawdown -- see
    TradingRepository.get_or_create_daily_baseline. min_notional is passed
    per call, since Binance's real MIN_NOTIONAL varies by symbol ($50 for
    BTCUSDT, $5 for SOLUSDT) -- see BrokerClient.get_min_notional.
    """
    def __init__(
        self,
        max_notional_per_order_pct: float = 0.10,
        max_daily_drawdown_pct: float = 0.05,
        max_concurrent_positions: int = 4,
        max_aggregate_notional_pct: float = 0.50,
        reference_leverage: float = MAX_LEVERAGE,
    ):
        self.max_notional_pct = max_notional_per_order_pct
        self.max_drawdown = max_daily_drawdown_pct
        self.max_concurrent_positions = max_concurrent_positions
        self.max_aggregate_notional_pct = max_aggregate_notional_pct
        self.reference_leverage = reference_leverage

    def _capacity(self, equity_baseline: float) -> float:
        return equity_baseline * self.reference_leverage

    def validate_order(
        self,
        symbol: str,
        price: float,
        quantity: float,
        equity_baseline: float,
        min_notional: float,
    ):
        """
        Validates one order against max_notional_pct of the capacity (see the
        class docstring) and the exchange's real per-symbol minimum notional.
        Raises RiskViolationError if the order breaches either bound.
        """
        if price <= 0 or quantity <= 0:
            raise RiskViolationError(f"Invalid order parameters: Price={price}, Qty={quantity}")

        notional = price * quantity
        max_notional = self._capacity(equity_baseline) * self.max_notional_pct
        if notional > max_notional:
            logger.warning(f"Order rejected: Notional {notional:.2f} > per-order cap {max_notional:.2f}")
            raise RiskViolationError(
                f"Order notional {notional:.2f} exceeds the per-order cap of ${max_notional:.2f} "
                f"({max_notional / equity_baseline * 100:.0f}% of ${equity_baseline:,.2f} equity)"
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
    ) -> bool:
        """
        Validates a new entry against portfolio-wide constraints: how many
        positions are already open (or pending), and the total notional
        across all of them, capped at max_aggregate_notional_pct of the
        capacity (see the class docstring).
        """
        if open_position_count >= self.max_concurrent_positions:
            raise RiskViolationError(
                f"Max concurrent positions reached ({open_position_count}/"
                f"{self.max_concurrent_positions} open or pending); new entry rejected."
            )

        max_aggregate = self._capacity(equity_baseline) * self.max_aggregate_notional_pct
        projected_total = current_aggregate_notional + new_order_notional
        if projected_total > max_aggregate:
            raise RiskViolationError(
                f"Aggregate notional {projected_total:.2f} would exceed the ${max_aggregate:.2f} cap "
                f"({max_aggregate / equity_baseline * 100:.0f}% of ${equity_baseline:,.2f} equity); new entry rejected."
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
