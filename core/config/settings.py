from typing import Literal
from pydantic_settings import BaseSettings, SettingsConfigDict

class Settings(BaseSettings):
    """
    Global application settings loaded from environment variables or a .env file.
    Pydantic will automatically parse and validate these types.
    """
    # Exchange Credentials
    BINANCE_API_KEY: str = ""
    BINANCE_API_SECRET: str = ""
    BINANCE_TESTNET: bool = True

    # --- Trading mode gate -------------------------------------------------
    # "paper"  -> PaperBrokerClient is the only broker ever constructed for
    #             live order routing. This is the default everywhere
    #             (local .env, docker-compose) until explicitly flipped.
    # "live"   -> BinanceRestClient + the real user-data-stream become the
    #             active broker. Requires real (or testnet) API credentials.
    TRADING_MODE: Literal["paper", "live"] = "paper"

    # Starting simulated equity for the paper broker's account/PnL math.
    INITIAL_PAPER_BALANCE: float = 10000.0

    # --- Risk ---------------------------------------------------------------
    MAX_NOTIONAL_PER_ORDER: float = 2000.0
    MAX_CONCURRENT_POSITIONS: int = 4
    MAX_AGGREGATE_NOTIONAL: float = 6000.0
    MAX_DAILY_DRAWDOWN_PCT: float = 0.05

    # --- Database Configuration (TimescaleDB / PostgreSQL) ------------------
    DB_HOST: str = "localhost"
    DB_PORT: int = 5432
    DB_USER: str = "postgres"
    DB_PASSWORD: str = "postgres"
    DB_NAME: str = "trading_db"

    # --- API Server Configuration --------------------------------------------
    API_HOST: str = "0.0.0.0"
    API_PORT: int = 8000
    LOG_LEVEL: str = "INFO"

    # Shared secret required (via `X-API-Key` header) on every mutating
    # dashboard endpoint (bot actions, settings, emergency stop/reset).
    # Empty string means "not configured" and is treated as a startup
    # warning, not an open door — see apps/api/dependencies.py.
    INTERNAL_API_KEY: str = ""

    # Base URL the worker process uses to reach the API process for
    # dashboard push notifications (ticks/logs/signals). Must be overridden
    # to the docker-compose service name (http://api:8000) when the worker
    # and API run in separate containers, since "localhost" inside the
    # worker container does not resolve to the api container.
    INTERNAL_API_BASE_URL: str = "http://localhost:8000"

    # --- Networking ----------------------------------------------------------
    HTTP_TIMEOUT_SECONDS: float = 10.0
    RECONCILE_INTERVAL_SECONDS: float = 15.0
    STALE_ORDER_TIMEOUT_SECONDS: float = 30.0

    @property
    def binance_rest_base(self) -> str:
        """Dynamically resolve the REST API base URL based on the environment."""
        if self.BINANCE_TESTNET:
            return "https://testnet.binancefuture.com"
        return "https://fapi.binance.com"

    @property
    def binance_ws_base(self) -> str:
        """Dynamically resolve the WebSocket API base URL based on the environment."""
        if self.BINANCE_TESTNET:
            return "wss://stream.binancefuture.com/ws"
        return "wss://fstream.binance.com/ws"

    @property
    def database_url(self) -> str:
        """Constructs the async asyncpg connection string for SQLAlchemy."""
        return f"postgresql+asyncpg://{self.DB_USER}:{self.DB_PASSWORD}@{self.DB_HOST}:{self.DB_PORT}/{self.DB_NAME}"

    # Tell Pydantic to read from the .env file and ignore any extra variables found there
    model_config = SettingsConfigDict(
        env_file=".env", 
        env_file_encoding="utf-8", 
        extra="ignore"
    )

# Instantiate a global settings object to be imported across the application
settings = Settings()