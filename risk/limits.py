from core.exceptions import RiskViolationError
from core.logging import setup_logger

logger = setup_logger("RiskLimits")

class RiskEngine:
    """
    Evaluates generated trade signals against hard operational constraints 
    before they are passed to the Order Management System.
    """
    def __init__(self, max_notional_per_order: float = 10000.0, max_daily_drawdown_pct: float = 0.05):
        self.max_notional = max_notional_per_order
        self.max_drawdown = max_daily_drawdown_pct

    def validate_order(self, symbol: str, price: float, quantity: float):
        """
        Validates an individual order request.
        Raises RiskViolationError if the order breaches defined bounds.
        """
        if price <= 0 or quantity <= 0:
            raise RiskViolationError(f"Invalid order parameters: Price={price}, Qty={quantity}")
            
        notional = price * quantity
        if notional > self.max_notional:
            logger.warning(f"Order rejected: Notional {notional} > Limit {self.max_notional}")
            raise RiskViolationError(f"Order notional {notional} exceeds maximum limit of {self.max_notional}")
            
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