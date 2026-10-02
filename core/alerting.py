import asyncio
from typing import Optional

import httpx

from core.config.settings import settings
from core.exceptions import ConfigurationError
from core.logging import setup_logger

logger = setup_logger("Alerting")

# Delivery attempts per alert, and the longest wait between them (a webhook's
# own Retry-After is honoured up to this).
_ATTEMPTS = 3
_MAX_WAIT_SECONDS = 30.0
_TIMEOUT_SECONDS = 5.0
# Alerts waiting for the delivery worker; beyond this a burst drops the newest
# (logged) rather than growing without bound.
_QUEUE_SIZE = 200

# The queue (kept across a worker restart, so nothing waiting is lost) and the
# event loop it belongs to; _worker_loop is set while run_alert_worker runs --
# send_alert then queues instead of sending.
_queue: Optional[asyncio.Queue] = None
_queue_loop: Optional[asyncio.AbstractEventLoop] = None
_worker_loop: Optional[asyncio.AbstractEventLoop] = None


async def send_alert(title: str, message: str, level: str = "critical") -> None:
    """
    Webhook notification for events that shouldn't require someone to be
    grep-ing logs to notice: kill switch trigger, a duplicate-instance
    startup rejection, a live position-ledger mismatch.

    No-ops if ALERT_WEBHOOK_URL isn't configured, which is only allowed
    in paper mode (see require_alerts_in_live_mode). Never raises: a failed
    alert must not take down the caller.

    Returns at once in a process running run_alert_worker (the engine and
    the monitor): the alert is queued and delivered in the background. It
    used to be sent inline -- fill handling and order placement waited up to
    5 s on every alert, and a Discord rate limit (HTTP 429) silently lost it
    (#13/#17 in SAFETY_AUDIT_2026-10-02_REVISED.md). Without a worker (the
    supervisor, a one-off script) it's delivered directly, with the same
    retries.

    Sends both `text` (Slack incoming-webhook format) and `content`
    (Discord incoming-webhook format) in one payload; each service reads
    only the key it recognizes, so this works unmodified with either
    without needing to know which one the user has configured.
    """
    if not settings.ALERT_WEBHOOK_URL:
        return
    body = f"[{level.upper()}] {title}\n{message}"
    if _queue is not None and _worker_loop is _running_loop():
        try:
            _queue.put_nowait((title, body))
        except asyncio.QueueFull:
            logger.error(f"Alert queue full -- dropped alert {title!r}.")
        return
    await _deliver(title, body)


def _running_loop() -> Optional[asyncio.AbstractEventLoop]:
    try:
        return asyncio.get_running_loop()
    except RuntimeError:
        return None


async def run_alert_worker() -> None:
    """Delivers queued alerts one at a time, in order, for as long as it runs
    (a background loop of the engine and the monitor)."""
    global _queue, _queue_loop, _worker_loop
    loop = _running_loop()
    if _queue is None or _queue_loop is not loop:
        _queue, _queue_loop = asyncio.Queue(maxsize=_QUEUE_SIZE), loop
    _worker_loop = loop
    try:
        while True:
            title, body = await _queue.get()
            try:
                await _deliver(title, body)
            finally:
                _queue.task_done()
    finally:
        _worker_loop = None              # send_alert falls back to sending directly


async def flush_alerts(timeout: float = 10.0) -> None:
    """Waits (up to `timeout`) for queued alerts to go out -- before a
    process exits on purpose, so its last alert isn't lost with it."""
    if _queue is None or _worker_loop is not _running_loop():
        return
    try:
        await asyncio.wait_for(_queue.join(), timeout)
    except asyncio.TimeoutError:
        logger.error(f"{_queue.qsize()} alert(s) still unsent after {timeout:g}s.")


def _retry_wait(response: httpx.Response, attempt: int) -> float:
    """The webhook's own Retry-After (header, or Discord's retry_after in the
    body), else 1, 2, 4 ... seconds."""
    wait = None
    try:
        wait = float(response.headers.get("Retry-After") or response.json().get("retry_after"))
    except Exception:
        pass
    return min(_MAX_WAIT_SECONDS, wait if wait and wait > 0 else 2.0 ** (attempt - 1))


async def _deliver(title: str, body: str) -> bool:
    """Posts one alert, retrying a rate limit, a server error or a network
    failure; a refusal (other 4xx) is logged, not retried."""
    for attempt in range(1, _ATTEMPTS + 1):
        try:
            async with httpx.AsyncClient(timeout=_TIMEOUT_SECONDS) as client:
                response = await client.post(settings.ALERT_WEBHOOK_URL, json={"text": body, "content": body})
        except Exception as e:
            reason, wait = f"{type(e).__name__}: {e}", 2.0 ** (attempt - 1)
        else:
            if response.status_code < 300:
                return True
            if response.status_code != 429 and response.status_code < 500:
                logger.error(f"Alert webhook refused {title!r}: HTTP {response.status_code} {response.text[:200]}")
                return False
            reason, wait = f"HTTP {response.status_code}", _retry_wait(response, attempt)
        if attempt < _ATTEMPTS:
            logger.warning(f"Alert {title!r} not delivered ({reason}); retrying in {wait:g}s.")
            await asyncio.sleep(wait)
    logger.error(f"Failed to send alert webhook ({title!r}) after {_ATTEMPTS} attempts: {reason}")
    return False


def require_alerts_in_live_mode(cfg=settings) -> None:
    """
    Called at engine and monitor startup. Live trading without an alert
    channel means a naked position, a failed close-all or a crashed process
    is only seen by someone reading log files -- so refuse to start instead.
    Paper mode may run without one.
    """
    if cfg.TRADING_MODE == "live" and not cfg.ALERT_WEBHOOK_URL.strip():
        raise ConfigurationError(
            "ALERT_WEBHOOK_URL is empty. Live trading needs an alert channel: set it in .env "
            "to a Slack or Discord incoming-webhook URL, then start again."
        )
