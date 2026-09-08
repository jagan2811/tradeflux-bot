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

    def validate_signal(self, symbol: str, price: float, quantity: float) -> bool:
        """Validates a signal against all risk parameters before execution."""
        if self.kill_switch.is_active:
            raise RiskViolationError("Execution blocked: Emergency Kill Switch is ACTIVE.")
            
        return self.limits.validate_order(symbol, price, quantity)