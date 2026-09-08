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
    
    # Database Configuration (TimescaleDB / PostgreSQL)
    DB_HOST: str = "localhost"
    DB_PORT: int = 5432
    DB_USER: str = "postgres"
    DB_PASSWORD: str = "postgres"
    DB_NAME: str = "trading_db"
    
    # API Server Configuration
    API_HOST: str = "0.0.0.0"
    API_PORT: int = 8000
    LOG_LEVEL: str = "INFO"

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