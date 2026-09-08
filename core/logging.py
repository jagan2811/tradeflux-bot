import logging
import sys
from core.config.settings import settings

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
        formatter = logging.Formatter(
            fmt="[%(asctime)s] [%(levelname)s] [%(name)s]: %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S"
        )
        handler.setFormatter(formatter)
        
        logger.addHandler(handler)
        
        # Prevent log messages from propagating to the root logger
        logger.propagate = False
        
    return logger