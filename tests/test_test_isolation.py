"""
Guards the isolation tests/conftest.py sets up: the suite must never talk to
the live trading database, a real broker, the alert webhook or the running
dashboard. If one of these fails, stop -- the other tests aren't safe to run.
"""
from conftest import TEST_DB_NAME, _live_db_name
from core.config.settings import settings
from database.connection import engine


def test_suite_uses_its_own_database():
    assert engine.url.database == TEST_DB_NAME
    assert engine.url.database != _live_db_name()


def test_suite_cannot_trade_alert_or_notify():
    assert settings.TRADING_MODE == "paper"
    assert settings.BINANCE_API_KEY == "" and settings.BINANCE_API_SECRET == ""
    assert settings.ALERT_WEBHOOK_URL == ""
    assert settings.INTERNAL_API_BASE_URL.endswith(":9")
