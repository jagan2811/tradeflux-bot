import httpx

from core.config.settings import settings
from core.logging import setup_logger

logger = setup_logger("Alerting")


async def send_alert(title: str, message: str, level: str = "critical") -> None:
    """
    Fire-and-forget webhook notification for events that shouldn't require
    someone to be grep-ing logs to notice: kill switch trigger, a
    duplicate-instance startup rejection, a live position-ledger mismatch.
    Every one of those happened silently this session and was only caught
    by manual investigation.

    No-ops if ALERT_WEBHOOK_URL isn't configured -- this is optional,
    additive alerting, never a hard dependency. Never raises: a failed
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
