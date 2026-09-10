import logging
import sys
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
