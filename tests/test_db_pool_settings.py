"""
Each process's database pool is sized from settings, so the cloud server can
keep the processes' total under the database's max_connections (a 2 GB
server's default limit ran out: "sorry, too many clients already").
"""
import yaml

from core.config.settings import Settings, settings
from database.connection import engine


def test_the_pool_is_sized_from_settings():
    assert engine.pool.size() == settings.DB_POOL_SIZE
    assert engine.pool._max_overflow == settings.DB_MAX_OVERFLOW


def test_the_pool_settings_come_from_the_environment(monkeypatch):
    monkeypatch.setenv("DB_POOL_SIZE", "5")
    monkeypatch.setenv("DB_MAX_OVERFLOW", "10")
    s = Settings()
    assert (s.DB_POOL_SIZE, s.DB_MAX_OVERFLOW) == (5, 10)


def test_docker_keeps_every_process_pool_under_the_database_limit():
    with open("docker-compose.yml", encoding="utf-8") as f:
        compose = yaml.safe_load(f)
    command = compose["services"]["timescaledb"]["command"]
    max_connections = int(next(a.split("=", 1)[1] for a in command if a.startswith("max_connections=")))
    apps = [name for name, svc in compose["services"].items() if "DB_POOL_SIZE" in (svc.get("environment") or {})]
    per_process = [int(compose["services"][n]["environment"]["DB_POOL_SIZE"])
                   + int(compose["services"][n]["environment"]["DB_MAX_OVERFLOW"]) for n in apps]
    assert len(apps) == 5
    # Room left for the engine's and backtest worker's LISTEN connections and a psql session.
    assert sum(per_process) + 10 <= max_connections
