<p align="center">
  <img src="docs/tradeflux-logo.png" alt="TradeFlux logo" width="96">
</p>

<h1 align="center">TradeFlux</h1>

<p align="center"><b>Trade smarter. Automate better.</b><br>
A self-hosted crypto futures trading bot for Binance USD-M, with a risk engine, a backtester and a live web dashboard.</p>

---

> **⚠️ Risk warning.** This is a personal project, not financial advice and not a finished product.
> Leveraged futures trading can lose more than you expect, quickly. The bot runs on the Binance
> **demo/testnet** by default and refuses a real account unless you deliberately configure it.
> Use it at your own risk.

## What it does

- **Runs many strategy bots at once:** one bot per coin, each running one of 14 built-in strategies (below). It trades on 1-minute candles streamed from Binance.
- **Places and tracks orders itself:** limit or market entries, take-profit and stop-loss orders resting on Binance, and reconciliation against the exchange so its records match what's really there.
- **Guards the account:** position sizing, caps on concurrent trades and margin, daily-loss and peak-drawdown limits, correlated-exposure caps, reserved margin, and an emergency stop that blocks new entries without closing positions.
- **Watches itself:** a monitor process checks heartbeats, market data and the exchange. An anomaly scanner runs about 25 checks for things like orphaned orders, positions without a take-profit and ledger mismatches. It can alert you through a Slack or Discord webhook and healthchecks.io.
- **Backtests:** it replays strategies over Binance's historical candles with the engine's own rules. You can compare runs and export trades, equity curves or a PDF report.

## The dashboard

A single-page React app served by the API, with sign-in (username + password, 7-day sessions).
It uses the **Slate** design in light and dark. Its pages:

| Area | Pages |
|---|---|
| Main | Dashboard (portfolio, P&L, equity curve), Live Signals, Notes, Goal Board |
| Markets | Market Overview (TradingView chart) |
| Trading | Bot Center (create/start/pause bots), Positions, Order History, Trade History |
| Analytics | Trading, Portfolio, Signal and Confidence analytics, Backtesting |
| System | Risk settings, Anomaly Scanner, Logs |

## Strategies

`GOAL_HUNTER_V1` · `GOAL_HUNTER_TRAILING_V1` · `EMA_CROSS_V1` · `MACD_CROSS_V1` · `BOLLINGER_V1` ·
`GRID_V1` · `SCALPER_PRO_V1` · `VWAP_REVERSION_V1` · `VWAP_SCALP_V1` · `VWAP_BOUNCE_V1` ·
`ADX_TREND_V1` · `VOLUME_BREAKOUT_V1` · `ATR_BREAKOUT_V1` · `CONFLUENCE_V1`

They're registered in [`strategies/registry.py`](strategies/registry.py). Each bot picks one, with its own settings.

## How it's built

```
Binance (REST + WebSockets)
   │
   ├── trading_engine   apps/worker/   strategies → risk checks → order manager → Binance
   ├── monitor_loop     apps/worker/   heartbeats, market data, drawdown, anomaly scanner
   ├── backtest worker  backtest/      queued backtests, never touches live orders
   └── api              apps/api/      FastAPI: dashboard, REST API, WebSocket, login
            │
       TimescaleDB / PostgreSQL  (database/, Alembic migrations)
```

**Stack:** Python 3.13, FastAPI, SQLAlchemy (async), asyncpg, Alembic, pandas/numpy, React 18 (precompiled with esbuild),
Tailwind CSS, Recharts, TimescaleDB, Docker Compose, and optionally a Cloudflare Tunnel.

| Folder | Contents |
|---|---|
| `apps/` | API server, dashboard (`apps/frontend`), engine and monitor workers |
| `strategies/` | Trading strategies |
| `execution/` | Binance broker, paper broker, order management (OMS) |
| `risk/` | Risk manager, limits, kill switch, drawdown, reserved margin |
| `monitoring/` | Anomaly scanner and checks |
| `backtest/` | Backtester (see [`backtest/README.md`](backtest/README.md)) |
| `database/` | Models, repository, migrations |
| `scripts/` | Setup, password, supervisor and maintenance scripts |
| `tests/` | pytest suite |

## Getting started

### 1. Configure

```bash
cp .env.example .env
```

Fill in `.env`. The file explains each setting. Key ones:

- `TRADING_MODE=paper` (default): no real orders, a simulated balance. `live` uses Binance.
- `BINANCE_TESTNET=True` (default): live trading goes to Binance's **demo** account. A real account also needs
  `MAINNET_CONFIRMATION` set exactly, or the engine refuses to start.
- `BINANCE_API_KEY` / `BINANCE_API_SECRET`: your API key, Futures enabled, **withdrawals disabled**.
- `INTERNAL_API_KEY`: a random string, for example `python -c "import secrets; print(secrets.token_urlsafe(32))"`.

Never commit `.env`. It's in `.gitignore`.

### 2. Run with Docker (recommended)

```bash
docker compose up -d --build
python3 scripts/set_dashboard_password.py   # once: dashboard username + password
docker compose up -d                        # pick up the login
```

This starts the database, migrations, API, engine, monitor and backtest worker. The dashboard is at
<http://127.0.0.1:8000>. It's bound to localhost only, on purpose.

### 3. Or run directly on Windows (Python 3.13)

```bash
python -m venv .venv && .venv\Scripts\activate
pip install -r requirements.txt
python -m scripts.bootstrap_db                         # migrations + default rows (needs PostgreSQL/TimescaleDB)
python -m scripts.set_dashboard_password
python -m scripts.supervisor                           # starts api, trading_engine and monitor_loop, restarts them if they exit
```

The supervisor is Windows-only. [`scripts/install_supervisor_task.ps1`](scripts/install_supervisor_task.ps1) installs it
as a scheduled task that starts at logon. On Linux, use Docker (above).

New bots start **Paused**. Start them in Bot Center when you're ready.

## Deploying to a server

- [`DEPLOY_DOMAIN.md`](DEPLOY_DOMAIN.md): a VPS (for example Vultr Tokyo) with the dashboard on your own domain through
  a Cloudflare Tunnel. No open ports, HTTPS, and optionally Cloudflare Access in front.
- [`DEPLOY_CLOUD.md`](DEPLOY_CLOUD.md): the same server reached privately over Tailscale.

Run only **one** bot per Binance account. Two engines with separate databases would both trade it.

## Tests

```bash
pytest -q
```

The suite needs a PostgreSQL database. It uses its own test database (`trading_db_test`) and migrates it itself.

## Safety notes

- Run on the demo account first. [`DEMO_DRILL_CHECKLIST.md`](DEMO_DRILL_CHECKLIST.md) triggers each
  safety control on purpose on the demo account. Any failure is a bug to fix before using real money.
- Before going live: use a new API key restricted to the server's IP with withdrawals off, set the risk limits deliberately,
  and start small.
- The design reviews are in [`SAFETY_AUDIT_2026-10-02_REVISED.md`](SAFETY_AUDIT_2026-10-02_REVISED.md) and
  [`ORDER_LIFECYCLE_AUDIT.md`](ORDER_LIFECYCLE_AUDIT.md).

## License

No license is granted. The code is public to read, but all rights are reserved.
