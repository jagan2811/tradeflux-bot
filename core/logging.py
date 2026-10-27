import logging
import sys
import threading
from core.config.settings import settings

if sys.platform == "win32":
    # Older Windows consoles (plain cmd.exe) don't interpret ANSI escape
    # codes unless ENABLE_VIRTUAL_TERMINAL_PROCESSING is turned on for the
    # handle -- this is the same trick colorama uses. Windows Terminal
    # already has it on by default, so this is a harmless no-op there.
    try:
        import ctypes
        kernel32 = ctypes.windll.kernel32
        kernel32.SetConsoleMode(kernel32.GetStdHandle(-11), 7)
    except Exception:
        pass

_RESET = "\x1b[0m"
_LEVEL_COLORS = {
    logging.WARNING:  "\x1b[33m",  # yellow
    logging.ERROR:    "\x1b[31m",  # red
    logging.CRITICAL: "\x1b[31m",  # red
}


class _ColorFormatter(logging.Formatter):
    """Colors WARNING (yellow) and ERROR/CRITICAL (red) lines so problems
    stand out at a glance in a live console; other levels are left plain.
    Skipped when stdout isn't a real terminal (redirected to a file, etc.)
    so logs stay clean of escape codes there."""

    def format(self, record: logging.LogRecord) -> str:
        message = super().format(record)
        color = _LEVEL_COLORS.get(record.levelno)
        if color and sys.stdout.isatty():
            return f"{color}{message}{_RESET}"
        return message


def setup_logger(name: str = "trading-bot") -> logging.Logger:
    """
    Configures and returns a standard logger instance.
    Prevents duplicate handlers if the logger is requested multiple times.
    """
    logger = logging.getLogger(name)

    # Map string log level from settings to logging module constants
    level = getattr(logging, settings.LOG_LEVEL.upper(), logging.INFO)
    logger.setLevel(level)

    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        handler.setLevel(level)

        # Format includes timestamp, log level, logger name, and the message
        formatter = _ColorFormatter(
            fmt="[%(asctime)s] [%(levelname)s] [%(name)s]: %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S"
        )
        handler.setFormatter(formatter)

        logger.addHandler(handler)

        # Prevent log messages from propagating to the root logger
        logger.propagate = False

    return logger


class _DashboardNotifyHandler(logging.Handler):
    """
    Best-effort forwards log records to the dashboard's Live System Events
    feed (POST /api/internal/log -> broadcast over /ws/logs), so problems
    and key trade events are visible from the dashboard's notification
    center without needing to watch this process's own terminal.

    Fire-and-forget on a background thread per record: log volume at
    WARNING+ (what this is normally attached at) is low, a request that
    hangs must never block the caller's own logging call, and losing a
    notification occasionally is fine — this is a convenience feed, not
    the system of record (the DB and this same terminal output still are).
    """

    def __init__(self, base_url: str):
        super().__init__()
        self._base_url = base_url.rstrip("/")

    def emit(self, record: logging.LogRecord) -> None:
        try:
            payload = {"level": record.levelname, "message": self.format(record)}
        except Exception:
            return
        threading.Thread(target=self._send, args=(payload,), daemon=True).start()

    def _send(self, payload: dict) -> None:
        try:
            import httpx
            from core.config.settings import settings
            httpx.post(f"{self._base_url}/api/internal/log", json=payload, timeout=2.0,
                       headers={"X-Internal-Token": settings.INTERNAL_API_KEY})
        except Exception:
            pass


def enable_dashboard_notifications(min_level: int = logging.WARNING) -> None:
    """
    Attaches _DashboardNotifyHandler to the root logger so every WARNING+
    record from any logger in this process — not just ones a call site
    explicitly wires up — reaches the dashboard's notification center.
    Call once at process startup. Worker processes (trading_engine.py,
    monitor_loop.py) should call this; api_server.py doesn't need to,
    since it can push into its own log_manager in-process without HTTP.
    """
    root = logging.getLogger()
    if any(isinstance(h, _DashboardNotifyHandler) for h in root.handlers):
        return
    handler = _DashboardNotifyHandler(settings.INTERNAL_API_BASE_URL)
    handler.setLevel(min_level)
    handler.setFormatter(logging.Formatter("%(message)s"))
    root.addHandler(handler)


def notify(level: str, message: str) -> None:
    """
    Explicitly pushes one event to the dashboard's notification center
    regardless of log level — for business events worth surfacing even at
    INFO (a position opening/closing) that would otherwise be filtered out
    by enable_dashboard_notifications()'s WARNING+ threshold.
    """
    handler = _DashboardNotifyHandler(settings.INTERNAL_API_BASE_URL)
    threading.Thread(target=handler._send, args=({"level": level, "message": message},), daemon=True).start()
