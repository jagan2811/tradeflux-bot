from typing import Optional

from risk.limits import RiskEngine
from risk.kill_switch import EmergencyKillSwitch
from core.exceptions import RiskViolationError
from core.logging import setup_logger

logger = setup_logger("RiskManager")

class RiskManager:
    """
    Centralized risk coordinator combining hard constraints (limits) 
    and emergency controls (kill switch).
    """
    def __init__(self, limits: RiskEngine, kill_switch: EmergencyKillSwitch):
        self.limits = limits
        self.kill_switch = kill_switch

    def validate_signal(
        self,
        symbol: str,
        price: float,
        quantity: float,
        equity_baseline: float,
        leverage: float,
        min_notional: float,
        open_position_count: int = 0,
        current_aggregate_notional: float = 0.0,
        current_equity: Optional[float] = None,
    ) -> bool:
        """
        Validates a signal against all risk parameters before execution:
        kill switch, per-order notional, and portfolio-wide exposure
        (concurrent position count + aggregate notional) -- the notional
        limits are percentages of equity_baseline * leverage (see
        RiskEngine's docstring for why leverage factors in), and
        min_notional is the exchange's real per-symbol minimum.

        current_equity (the account's real equity now) adds the daily loss
        check against equity_baseline, the day's starting equity.
        """
        if self.kill_switch.is_active:
            raise RiskViolationError("Execution blocked: Emergency Kill Switch is ACTIVE.")
        if current_equity is not None:
            self.limits.validate_account_drawdown(equity_baseline, current_equity)

        self.limits.validate_order(symbol, price, quantity, equity_baseline, leverage, min_notional)
        self.limits.validate_portfolio_exposure(
            open_position_count, current_aggregate_notional, price * quantity, equity_baseline, leverage
        )
        return True