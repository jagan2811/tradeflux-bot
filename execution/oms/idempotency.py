import hashlib
import time
from typing import Optional
from core.models.enums import OrderSide
from core.logging import setup_logger

logger = setup_logger("IdempotencyKeyGen")

class IdempotencyKeyGenerator:
    """
    Generates deterministic client order IDs to prevent duplicate order executions 
    (double-spending) during network retries or distributed signal processing.
    """
    
    @staticmethod
    def generate_client_order_id(
        strategy_id: str, 
        symbol: str, 
        side: OrderSide, 
        timestamp_ms: Optional[int] = None,
        window_ms: int = 1000
    ) -> str:
        """
        Creates a deterministic hash based on strategy, symbol, side, and a time window.
        By bucketing the timestamp into windows (e.g., 1000ms), multiple identical signals 
        in the same burst will generate the exact same client_order_id. The exchange will 
        then reject the duplicates.
        """
        if not timestamp_ms:
            timestamp_ms = int(time.time() * 1000)
            
        # Floor the timestamp to the nearest window
        time_bucket = timestamp_ms - (timestamp_ms % window_ms)
        
        raw_string = f"{strategy_id}:{symbol}:{side.value}:{time_bucket}"
        hashed = hashlib.sha256(raw_string.encode('utf-8')).hexdigest()[:16]
        
        # Binance requires client order IDs to be max 36 chars.
        # Format: NXS_[16 char hash]
        client_order_id = f"NXS_{hashed}"
        
        logger.debug(f"Generated idempotency key: {client_order_id} (Bucket: {time_bucket})")
        return client_order_id

    @staticmethod
    def generate_exit_order_id(position_id: int, leg: str) -> str:
        """
        Deterministic id for a bracket exit order (TP or SL) tied to a
        specific position. Naturally unique/idempotent since position_id
        is a DB-generated primary key that is never reused — no time
        bucketing needed the way entry orders require it.
        """
        return f"NXS_EXIT_{position_id}_{leg}"