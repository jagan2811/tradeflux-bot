import httpx

from core.config.settings import settings
from core.exceptions import ConfigurationError
from core.logging import setup_logger

logger = setup_logger("Alerting")


async def send_alert(title: str, message: str, level: str = "critical") -> None:
    """
    Fire-and-forget webhook notification for events that shouldn't require
    someone to be grep-ing logs to notice: kill switch trigger, a
    duplicate-instance startup rejection, a live position-ledger mismatch.
    Every one of those happened silently this session and was only caught
    by manual investigation.

    No-ops if ALERT_WEBHOOK_URL isn't configured, which is only allowed
    in paper mode (see require_alerts_in_live_mode). Never raises: a failed
    alert must not take down the caller.

    Sends both `text` (Slack incoming-webhook format) and `content`
    (Discord incoming-webhook format) in one payload; each service reads
    only the key it recognizes, so this works unmodified with either
    without needing to know which one the user has configured.
    """
    if not settings.ALERT_WEBHOOK_URL:
        return
    body = f"[{level.upper()}] {title}\n{message}"
    try:
        async with httpx.AsyncClient(timeout=5.0) as client:
            await client.post(settings.ALERT_WEBHOOK_URL, json={"text": body, "content": body})
    except Exception as e:
        logger.error(f"Failed to send alert webhook ({title!r}): {e}")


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
