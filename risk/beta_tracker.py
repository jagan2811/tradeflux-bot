"""
Each coin's beta to BTC for the live BTC-weighted exposure cap
(risk/exposure_rules.py) -- measured exactly as the backtester measures it:
slope of hourly log returns over the last 30 days.

Hourly candles come from the exchange's public klines endpoint (no API
key). The first load fetches 30 days per coin; after that each hourly
refresh fetches only the last few hours. Requests go one at a time with a
gap between them, and a refresh stops at the first rate-limit answer
(HTTP 429/418) or once the shared request-weight counter passes half the
exchange's per-minute limit -- these calls share the engine's IP, and a
burst of public requests got that IP briefly banned once (1 Oct 2026),
cutting off the engine's own calls.
"""
import asyncio
import statistics
from datetime import datetime
from typing import Callable, Dict, Iterable, List, Optional

import httpx
import numpy as np

from core.logging import setup_logger
from core.time_utils import utcnow
from risk.exposure_rules import rolling_betas

logger = setup_logger("BetaTracker")

HOUR_MS = 3_600_000
REFERENCE_SYMBOL = "BTCUSDT"


class BetaTracker:
    REQUEST_GAP_SECONDS = 1.0
    REFRESH_SECONDS = 3600
    RETRY_SECONDS = 300            # after a refresh that didn't finish
    WEIGHT_CEILING = 1200          # half of Binance Futures' 2,400 per minute

    def __init__(self, base_url: str, symbols: Callable[[], Iterable[str]], lookback_hours: int = 720,
                 reference: str = REFERENCE_SYMBOL, transport: Optional[httpx.AsyncBaseTransport] = None):
        self.base_url = base_url
        self._transport = transport
        self._symbols = symbols
        self.lookback_hours = lookback_hours
        self.reference = reference
        # symbol -> {hour open time (ms): close}
        self._closes: Dict[str, Dict[int, float]] = {}
        self.betas: Dict[str, float] = {}
        self.updated_at: Optional[datetime] = None
        self.last_error: Optional[str] = None

    # --- Reading ---------------------------------------------------------------------

    def beta(self, symbol: str) -> Optional[float]:
        """The coin's latest beta, or None before it has been measured."""
        return self.betas.get(symbol)

    def status(self) -> Dict:
        values = [b for b in self.betas.values() if np.isfinite(b)]
        return {
            "betas_updated_at": self.updated_at.isoformat() + "Z" if self.updated_at else None,
            "coins": len(values),
            "median_beta": statistics.median(values) if values else None,
            "last_error": self.last_error,
        }

    # --- Refreshing ------------------------------------------------------------------

    async def run(self, is_running: Callable[[], bool]) -> None:
        while is_running():
            finished = False
            try:
                finished = await self.refresh()
            except Exception as e:
                self.last_error = str(e)
                logger.error(f"Beta refresh failed: {e}")
            await asyncio.sleep(self.REFRESH_SECONDS if finished else self.RETRY_SECONDS)

    async def refresh(self) -> bool:
        """Fetches new hourly candles and recomputes every beta. Returns False
        when it stopped early (rate limit, weight ceiling); the betas then
        keep their previous values."""
        symbols = sorted(set(self._symbols()) | {self.reference})
        async with httpx.AsyncClient(base_url=self.base_url, timeout=15, transport=self._transport) as client:
            for i, symbol in enumerate(symbols):
                if i:
                    await asyncio.sleep(self.REQUEST_GAP_SECONDS)
                if not await self._fetch(client, symbol):
                    return False
        self._recompute(symbols)
        self.last_error = None
        return True

    def _limit_for(self, symbol: str, now_ms: int) -> int:
        known = self._closes.get(symbol)
        if not known:
            return self.lookback_hours + 1
        missing = (now_ms - max(known)) // HOUR_MS + 2
        return int(min(self.lookback_hours + 1, max(2, missing)))

    async def _fetch(self, client: httpx.AsyncClient, symbol: str) -> bool:
        now_ms = int(utcnow().timestamp() * 1000)
        limit = self._limit_for(symbol, now_ms)
        response = await client.get("/fapi/v1/klines", params={"symbol": symbol, "interval": "1h", "limit": limit})
        if response.status_code in (418, 429):
            self.last_error = f"rate limited (HTTP {response.status_code}) -- retrying later"
            logger.warning(f"Beta refresh stopped at {symbol}: HTTP {response.status_code}.")
            return False
        if response.status_code == 400:
            return True                                # not a listed symbol: skip it
        response.raise_for_status()
        rows = response.json()
        closes = self._closes.setdefault(symbol, {})
        for r in rows:
            if int(r[6]) < now_ms:                     # closed candles only
                closes[int(r[0])] = float(r[4])
        cutoff = now_ms - (self.lookback_hours + 2) * HOUR_MS
        for t in [t for t in closes if t < cutoff]:
            del closes[t]
        weight = response.headers.get("x-mbx-used-weight-1m")
        if weight is not None and int(weight) > self.WEIGHT_CEILING:
            self.last_error = f"request weight {weight}/min -- pausing until the next refresh"
            logger.warning(f"Beta refresh paused at {symbol}: shared request weight {weight}/min.")
            return False
        return True

    def _recompute(self, symbols: List[str]) -> None:
        ref = self._closes.get(self.reference)
        if not ref:
            return
        hours = sorted(ref)[-(self.lookback_hours + 1):]
        reference = np.array([ref[h] for h in hours])
        coins = [s for s in symbols if s in self._closes]
        closes = np.column_stack([[self._closes[s].get(h, np.nan) for h in hours] for s in coins])
        last = rolling_betas(closes, reference, self.lookback_hours)[-1]
        self.betas = {s: float(b) for s, b in zip(coins, last) if np.isfinite(b)}
        self.updated_at = utcnow()
        logger.info(f"Betas to {self.reference} updated for {len(self.betas)} coins "
                    f"(median {statistics.median(self.betas.values()) if self.betas else 0:.2f}).")
