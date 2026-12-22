from typing import Literal
from pydantic_settings import BaseSettings, SettingsConfigDict

# Binance Futures' standard taker fee, charged once per side (entry +
# exit = round trip). A fixed real-exchange fee, not a user/env
# preference, so it's a plain constant here rather than a Settings
# field -- shared by execution/brokers/paper_broker.py (to simulate it)
# and any strategy whose advertised target return needs to net it out.
# Without this, this codebase's TP/SL math was otherwise fee-blind
# almost everywhere: GoalHunterStrategy's "target_roi_pct" is computed
# as a pure price-move-times-leverage figure with nothing subtracted for
# the ~0.08% round-trip cost, so a bot advertising (and the Goal Board
# tracking) a "10% per trade" target was actually promising 10% gross,
# not net. VWAPScalpStrategy already worked around this manually (a
# slightly-higher default target_pct, see its own docstring) before this
# shared constant existed.
TAKER_FEE_PCT = 0.04  # percent, i.e. 0.04% notional per side
ROUND_TRIP_TAKER_FEE_PCT = TAKER_FEE_PCT * 2  # 0.08%, entry + exit

# Highest leverage a bot may be set to (bot settings are validated against
# it), and the fixed reference RiskEngine scales its aggregate notional cap
# by -- so the cap never grows when a bot's leverage is raised. See RiskEngine.
MAX_LEVERAGE = 50
# The per-order cap's own reference: it stayed at 20x when MAX_LEVERAGE went
# from 20 to 50, so one order is still at most 5% x 20 = 100% of equity.
PER_ORDER_REFERENCE_LEVERAGE = 20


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

    # Trading a real (mainnet) account -- TRADING_MODE=live with
    # BINANCE_TESTNET=False -- also needs this set to exactly
    # MAINNET_CONFIRMATION_PHRASE; the engine refuses to start otherwise
    # (risk/limits.py require_mainnet_confirmation). Flipping one boolean
    # shouldn't be all it takes to trade real money.
    MAINNET_CONFIRMATION: str = ""

    # Starting simulated equity for the paper broker's account/PnL math.
    INITIAL_PAPER_BALANCE: float = 10000.0

    # --- Risk ---------------------------------------------------------------
    # Percentages of the day's frozen starting equity (not fixed dollar
    # amounts, which go stale as the account grows or shrinks) -- see
    # RiskEngine's docstring. MAX_AGGREGATE_NOTIONAL_PCT is deliberately
    # less than MAX_NOTIONAL_PER_ORDER_PCT * MAX_CONCURRENT_POSITIONS so
    # positions can't all simultaneously sit at their individual max with
    # zero margin buffer left.
    MAX_NOTIONAL_PER_ORDER_PCT: float = 0.05
    # Raised from 6 -> 12 once the bot roster grew to 19 -- at 6, several
    # bots' otherwise-valid, high-confidence signals were silently rejected
    # by this cap whenever other bots already held all 6 slots (confirmed
    # live: Scalper Pro BTC generated 9 real signals over 8 hours, several
    # above the 80% confidence threshold, and every single one was blocked
    # here since exactly 6 positions were already open each time). Raised
    # again to 15 to let even more of the 19 bots hold a position at once.
    # Raised again to 40 for the top-20 -> top-50 roster expansion (19 -> 55
    # bots), keeping roughly the same per-bot slot ratio as before rather
    # than leaving 36 new bots to starve for the same 15 slots.
    # MAX_AGGREGATE_NOTIONAL_PCT stays the binding exposure cap either way
    # (0.05 * 40 = 2.0 >> 0.50), so this doesn't loosen total risk exposure —
    # it just lets more small positions share it instead of a few bots
    # hoarding all the slots.
    MAX_CONCURRENT_POSITIONS: int = 40
    MAX_AGGREGATE_NOTIONAL_PCT: float = 0.50
    MAX_DAILY_DRAWDOWN_PCT: float = 0.05

    # Most of the account's equity one trade may lose if its stop-loss is hit
    # (0.005 = 0.5%): an entry that would lose more is shrunk to fit -- never
    # enlarged. Sizes are otherwise a fixed amount per bot, so a stopped
    # trade's loss depended only on the coin's volatility. Bots without a
    # stop-loss are bounded by the notional caps only. See
    # OrderManager._cap_to_max_risk; checked at engine start.
    MAX_RISK_PER_TRADE_PCT: float = 0.005

    # How far equity may fall below its highest point -- across days, unlike
    # the daily loss limit -- before new entries are blocked until reset from
    # the Risk tab (0.20 = 20%). See risk/peak_drawdown.py; checked at start.
    MAX_DRAWDOWN_FROM_PEAK_PCT: float = 0.20

    # Global gate on OPENING short positions (a strategy signal that would
    # start a new short, not a SELL that closes an existing long -- see
    # OrderManager.submit_entry, which is only ever called for entries).
    # OFF by default: long-only was the assumed behavior everywhere else in
    # this file's risk math, and turning shorts on doubles the number of
    # directions that can simultaneously lose across the shared cross-margin
    # wallet. Live-adjustable from the dashboard's Risk tab without a
    # restart -- see trading_engine.py's _poll_allow_short_positions.
    ALLOW_SHORT_POSITIONS: bool = False

    # Strategies emit a signal for every crossover/pattern they detect, but
    # only the ones they're most sure about should actually risk capital --
    # low-confidence signals still show up in the dashboard's signal feed
    # (so their hit rate can be judged) but are not traded. 0.80 was chosen
    # after most open positions were sitting at a loss simultaneously.
    MIN_SIGNAL_CONFIDENCE: float = 0.80

    # A signal whose candle closed longer ago than this is dropped instead of
    # traded: prices have moved on since. Normally a signal is handled within
    # a second or two of its candle closing; this only bites when signals
    # back up (slow broker calls, a reconnect replaying messages).
    STALE_SIGNAL_SECONDS: float = 20.0

    # --- Database Configuration (TimescaleDB / PostgreSQL) ------------------
    DB_HOST: str = "localhost"
    DB_PORT: int = 5432
    DB_USER: str = "postgres"
    DB_PASSWORD: str = "postgres"
    DB_NAME: str = "trading_db"
    # Connections each process may hold: a pool of DB_POOL_SIZE plus up to
    # DB_MAX_OVERFLOW more under load. Every process (engine, monitor, API,
    # backtest worker) has its own, and their total must stay under the
    # database's max_connections -- docker-compose.yml sets both for the
    # cloud server, where a 2 GB box's default limit was too low for 4 x 30.
    DB_POOL_SIZE: int = 20
    DB_MAX_OVERFLOW: int = 10

    # --- API Server Configuration --------------------------------------------
    API_HOST: str = "0.0.0.0"
    API_PORT: int = 8000
    LOG_LEVEL: str = "INFO"

    # Shared secret required (via `X-API-Key` header) on every mutating
    # dashboard endpoint (bot actions, settings, emergency stop/reset).
    # Empty string means "not configured" and is treated as a startup
    # warning, not an open door — see apps/api/dependencies.py.
    INTERNAL_API_KEY: str = ""

    # Dashboard login (core/auth.py). One account: set both with
    # `python3 scripts/set_dashboard_password.py`, which stores only a scrypt
    # hash. With login on and no account set, the dashboard stays locked.
    # Off only for the test suite and local experiments.
    DASHBOARD_AUTH_ENABLED: bool = True
    DASHBOARD_USERNAME: str = ""
    DASHBOARD_PASSWORD_HASH: str = ""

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
    # Once an order has been *positively confirmed* still resting on the
    # broker (order_executions.last_checked_at set), reconciliation backs
    # off to this much slower cadence instead of re-verifying it every
    # RECONCILE_INTERVAL_SECONDS for its entire lifetime (a bracket order
    # can rest for hours). An order that hasn't yet been confirmed (fresh,
    # or mid-miss-streak) stays on the tight RECONCILE_INTERVAL_SECONDS
    # cadence regardless -- this only relaxes checking on orders nothing
    # is wrong with, which is what caused the unbounded, ever-growing API
    # load that occasionally tripped Binance's rate limit and got
    # misread as "order doesn't exist" (see binance_rest.py's
    # _RATE_LIMIT_STATUS_CODES handling).
    RECONCILE_RECHECK_INTERVAL_SECONDS: float = 300.0

    # How often monitor_loop.py re-checks drawdown/stale orders. Lowered
    # from a hardcoded 30s -- crypto can move enough in 30s that a slower
    # check meaningfully delays the drawdown kill switch tripping.
    MONITOR_LOOP_INTERVAL_SECONDS: float = 5.0

    # A ledger mismatch (our position size vs. the broker's) must persist
    # across this many consecutive _poll_position_reconciliation checks
    # (each MONITOR_LOOP_INTERVAL_SECONDS-independent -- see
    # trading_engine.py, which polls this every 60s) before it's escalated
    # to CRITICAL + an alert. Confirmed live: a real fill's execution
    # report can lag the broker's own state by several minutes under real
    # concurrent multi-bot load (the separate order-level reconciliation
    # loop, not the user-data-stream, ends up being what actually catches
    # it) -- self-healing mismatches observed taking up to ~4.3 minutes to
    # resolve on their own. Below this threshold, a mismatch logs at
    # WARNING (no alert) instead of screaming "needs manual review" for
    # something that's very likely already resolving itself.
    POSITION_MISMATCH_ALERT_AFTER_CHECKS: int = 3

    # How often OrderManager.reconcile_broker_state() runs -- a bidirectional
    # sweep of the broker's own open-order book (regular + algo/conditional)
    # against the DB, in both directions: (1) an order the DB still thinks
    # is open but the broker no longer shows -- resolved immediately here
    # instead of waiting for resolve_stale_orders()'s own age-gated/backoff
    # cadence, directly closing the gap that produces the LEDGER MISMATCH
    # alerts above; (2) an order resting on the broker with no matching
    # open row in the DB at all -- invisible to every other check, since
    # resolve_stale_orders() only ever looks at orders it already knows
    # about. Deliberately more frequent than RECONCILE_INTERVAL_SECONDS'
    # per-order recheck backoff, since this one bulk call covers every
    # symbol at once rather than one order at a time.
    BROKER_RECONCILE_INTERVAL_SECONDS: float = 30.0

    # --- Alerting --------------------------------------------------------------
    # Optional webhook for critical events (kill switch, duplicate-instance
    # rejection, position-ledger mismatch). Works with Slack or Discord
    # incoming webhooks unmodified (see core/alerting.py). Empty = disabled,
    # not a hard dependency -- nothing in this app requires it to run.
    ALERT_WEBHOOK_URL: str = ""

    # Outside-in uptime checks (core/healthchecks.py): each process pings its
    # check's URL about once a minute while healthy, and healthchecks.io
    # alerts when the pings stop. Empty = that check is off.
    HEALTHCHECK_SUPERVISOR_URL: str = ""
    HEALTHCHECK_ENGINE_URL: str = ""
    HEALTHCHECK_MONITOR_URL: str = ""

    @property
    def binance_rest_base(self) -> str:
        """
        Dynamically resolve the REST API base URL based on the environment.

        Binance has renamed/migrated Futures Testnet to "Demo Trading":
        the old testnet.binancefuture.com web UI now hard-redirects to
        demo.binance.com (which requires logging in with a real Binance
        account, not the old separate testnet-only signup). Confirmed
        directly that testnet.binancefuture.com and demo-fapi.binance.com
        return identical data (same price to the decimal, same
        timestamp) for the same symbol — same backend, new official
        hostname. Using the current name here so this doesn't depend on
        the old alias staying up indefinitely.
        """
        if self.BINANCE_TESTNET:
            return "https://demo-fapi.binance.com"
        return "https://fapi.binance.com"

    @property
    def binance_market_ws_base(self) -> str:
        """
        WebSocket base URL for tickers and candles. See binance_rest_base for
        why the demo uses this hostname.

        Binance split the real futures streams into /public, /market and
        /private and retired the old unprefixed URLs on 2026-04-23: those
        still accept the connection but never send a ticker, candle or
        account event (confirmed 2026-12-20). The demo still uses the old URLs.
        """
        if self.BINANCE_TESTNET:
            return "wss://demo-fstream.binance.com/ws"
        return "wss://fstream.binance.com/market/ws"

    def binance_user_ws_url(self, listen_key: str) -> str:
        """The user-data-stream's URL (order updates). See binance_market_ws_base."""
        if self.BINANCE_TESTNET:
            return f"wss://demo-fstream.binance.com/ws/{listen_key}"
        return (f"wss://fstream.binance.com/private/ws?listenKey={listen_key}"
                f"&events=ORDER_TRADE_UPDATE/listenKeyExpired")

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