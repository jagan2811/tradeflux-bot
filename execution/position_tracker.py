from dataclasses import dataclass, field
from typing import Dict
from core.models.enums import OrderSide
from core.logging import setup_logger

logger = setup_logger("PositionTracker")

@dataclass
class Position:
    symbol: str
    size: float = 0.0
    average_entry_price: float = 0.0
    unrealized_pnl: float = 0.0
    realized_pnl: float = 0.0

class PositionTracker:
    """
    In-memory tracker for live portfolio exposure and PnL calculations.
    Maintains average entry price and calculates mark-to-market PnL on tick updates.
    """
    def __init__(self):
        self.positions: Dict[str, Position] = {}

    def get_position(self, symbol: str) -> Position:
        if symbol not in self.positions:
            self.positions[symbol] = Position(symbol=symbol)
        return self.positions[symbol]

    def update_on_fill(self, symbol: str, side: OrderSide, fill_qty: float, fill_price: float):
        """Updates inventory and average entry price when an order executes."""
        pos = self.get_position(symbol)
        qty = fill_qty if side == OrderSide.BUY else -fill_qty
        
        # If adding to current position direction
        if (pos.size >= 0 and qty > 0) or (pos.size <= 0 and qty < 0):
            new_size = pos.size + qty
            # Volume-weighted average price (VWAP)
            pos.average_entry_price = (abs(pos.size) * pos.average_entry_price + abs(qty) * fill_price) / abs(new_size)
            pos.size = new_size
        else:
            # Reducing position or flipping
            if abs(qty) <= abs(pos.size):
                # Partial or full close: Calculate realized PnL
                price_diff = (fill_price - pos.average_entry_price) if pos.size > 0 else (pos.average_entry_price - fill_price)
                pos.realized_pnl += abs(qty) * price_diff
                pos.size += qty
                if pos.size == 0:
                    pos.average_entry_price = 0.0
            else:
                # Flipped position
                price_diff = (fill_price - pos.average_entry_price) if pos.size > 0 else (pos.average_entry_price - fill_price)
                pos.realized_pnl += abs(pos.size) * price_diff
                
                # New flipped size and price
                pos.size += qty
                pos.average_entry_price = fill_price
                
        logger.info(f"Position updated for {symbol} | Size: {pos.size} | Avg Entry: {pos.average_entry_price:.4f} | Realized PnL: {pos.realized_pnl:.2f}")

    def update_mark_price(self, symbol: str, current_price: float):
        """Calculates unrealized PnL based on the latest market tick."""
        pos = self.get_position(symbol)
        if pos.size == 0:
            pos.unrealized_pnl = 0.0
            return

        if pos.size > 0:
            pos.unrealized_pnl = (current_price - pos.average_entry_price) * pos.size
        else:
            pos.unrealized_pnl = (pos.average_entry_price - current_price) * abs(pos.size)