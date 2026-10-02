"""
Outside-in uptime alerts through healthchecks.io (or any compatible
server): each watched process calls its check's ping URL about once a
minute while healthy. When the calls stop -- the PC is off, asleep or
offline, the process crashed or froze -- the service notices from its side
and alerts by phone, email, Telegram or Discord. The in-app alerts
(core/alerting.py) can't cover that: they're sent from the machine that
just went down.

A process that is up but knows it's unhealthy reports a failure right away
(the URL + "/fail") with a one-line reason, rather than waiting for the
grace period to lapse. Only that reason leaves the machine -- no balances,
positions or keys.

Each URL comes from .env (HEALTHCHECK_*_URL); an empty one turns that
check off. Pings never raise: an unreachable service must not affect the
process doing the pinging.
"""
import time
import urllib.request
from typing import Optional

import httpx

from core.logging import setup_logger

logger = setup_logger("Healthchecks")

PING_EVERY_SECONDS = 60
_TIMEOUT_SECONDS = 10
_ERROR_LOG_EVERY_SECONDS = 600


def _target(url: str, ok: bool) -> str:
    return url.rstrip("/") if ok else url.rstrip("/") + "/fail"


class HealthcheckPinger:
    """One check's pings. Logs when the reported state changes and, at most
    every 10 minutes, when the service can't be reached."""

    def __init__(self, name: str, url: str):
        self.name = name
        self.url = (url or "").strip()
        self.last_ok: Optional[bool] = None
        self.last_ping_at: Optional[float] = None
        self._last_error_log = 0.0

    @property
    def enabled(self) -> bool:
        return bool(self.url)

    def _record(self, ok: bool, reason: Optional[str]) -> None:
        if ok != self.last_ok:
            if ok:
                logger.info(f"[HEALTHCHECK] {self.name}: reporting healthy.")
            else:
                logger.warning(f"[HEALTHCHECK] {self.name}: reporting a failure -- {reason}")
        self.last_ok, self.last_ping_at = ok, time.time()

    def _log_error(self, e: Exception) -> None:
        now = time.monotonic()
        if now - self._last_error_log >= _ERROR_LOG_EVERY_SECONDS:
            self._last_error_log = now
            logger.warning(f"[HEALTHCHECK] {self.name}: couldn't reach the ping URL: {e}")

    async def ping(self, ok: bool = True, reason: Optional[str] = None) -> bool:
        """Reports healthy (ok) or a failure with `reason`. True if delivered."""
        if not self.enabled:
            return False
        try:
            async with httpx.AsyncClient(timeout=_TIMEOUT_SECONDS) as client:
                response = await client.post(_target(self.url, ok), content=(reason or "")[:500].encode())
                response.raise_for_status()
        except Exception as e:
            self._log_error(e)
            return False
        self._record(ok, reason)
        return True

    def ping_sync(self, ok: bool = True, reason: Optional[str] = None) -> bool:
        """The same, blocking -- for the supervisor, which has no event loop."""
        if not self.enabled:
            return False
        try:
            request = urllib.request.Request(_target(self.url, ok), data=(reason or "")[:500].encode(), method="POST")
            with urllib.request.urlopen(request, timeout=_TIMEOUT_SECONDS) as response:
                if response.status >= 400:
                    raise OSError(f"HTTP {response.status}")
        except Exception as e:
            self._log_error(e)
            return False
        self._record(ok, reason)
        return True


# --- What each process counts as healthy --------------------------------------------------
# Pure, so they're unit-testable; the processes pass in their own state.

CANDLE_SILENCE_SECONDS = 180       # 1m candles: three missed in a row
RECONCILE_STALE_SECONDS = 300      # the broker check runs every 30 s
STARTUP_GRACE_SECONDS = 180
CHILD_DOWN_SECONDS = 120


def engine_problem(uptime: float, candle_age: Optional[float], reconcile_age: Optional[float],
                   entries_paused: Optional[str] = None, account_block: Optional[str] = None,
                   loops_down: Optional[str] = None) -> Optional[str]:
    """Why the trading engine isn't healthy, or None. Ages in seconds (None
    = never happened since start)."""
    if account_block:
        return f"Binance account setting blocks trading: {account_block}"
    if loops_down:
        return f"background loops down: {loops_down}"
    if entries_paused:
        return f"entries paused: {entries_paused}"
    if uptime < STARTUP_GRACE_SECONDS:
        return None
    if candle_age is None:
        return "no candles received from Binance since the engine started"
    if candle_age > CANDLE_SILENCE_SECONDS:
        return f"no candles from Binance for {candle_age / 60:.0f} min"
    if reconcile_age is None:
        return "hasn't confirmed its orders and positions with Binance since starting"
    if reconcile_age > RECONCILE_STALE_SECONDS:
        return f"last successful check against Binance was {reconcile_age / 60:.0f} min ago"
    return None


def supervisor_problem(down_for: dict) -> Optional[str]:
    """Why the supervisor's processes aren't all up, or None. `down_for`:
    process name -> seconds it has been down (absent when running)."""
    long_down = {name: secs for name, secs in down_for.items() if secs >= CHILD_DOWN_SECONDS}
    if not long_down:
        return None
    return "; ".join(f"{name} down for {secs / 60:.0f} min" for name, secs in sorted(long_down.items()))
