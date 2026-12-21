import asyncio
import os
import subprocess
import sys
import time
from pathlib import Path
from typing import Optional

import uvicorn
from fastapi import FastAPI, HTTPException, BackgroundTasks, WebSocket, WebSocketDisconnect, Depends, Query
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.gzip import GZipMiddleware

from apps.api.auth_api import router as auth_router
from apps.api.auth_gate import AuthGate
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field, model_validator
from sqlalchemy import bindparam, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession
from datetime import date, datetime, timedelta

from core.time_utils import to_epoch_ms, trading_day, utcfromtimestamp, utcnow

from database.connection import AsyncSessionLocal
from database.repository import TradingRepository
from core.config.settings import MAX_LEVERAGE, Settings, settings
from core.logging import setup_logger
from core.singleton_lock import register_pid, STALE_AFTER_SECONDS
from analytics.trade_analytics import compute_trade_analytics
from analytics.strategy_scorecard import compare_with_binance, compute_scorecard
from analytics import live_test
from analytics.portfolio_analytics import build_daily_series, compute_portfolio_analytics, ledger_value_at, mark_to_market
from analytics.dashboard import summarize_holdings, summarize_monthly_pnl, summarize_pnl_composition
from analytics.trade_history import fill_realized_pnl, summarize_fills
from analytics.order_history import STATUS_GROUPS, slippage_pct, summarize_orders
from analytics.positions_trend import TREND_RANGES, bucket_ends, build_positions_trend, change_pct, trend_window
from analytics import confidence_analysis, signal_analytics
from analytics.trade_size import ENTRY_QTY_JOIN, TRADE_SIZE
from monitoring import anomaly_scanner
from scripts.reset_local_state_after_exchange_reset import (
    archive_and_clear_ledger, check_exchange_clear, exchange_balance_state, get_table_counts, kill_switch_is_active,
    ledger_start, rebase_after_balance_reset, wipe_refusal,
)
from risk import emergency_events, peak_drawdown, reserved_margin
from risk.limits import RISK_SETTING_BOUNDS
from risk.margin import margin_level
from risk.position_rules import exit_price_problem
from execution.brokers.binance_rest import BinanceRestClient
from market_data.adapters.binance_symbol_validator import is_well_formed_symbol, symbol_exists_on_binance, get_live_price
from core.ws_manager import manager
from apps.api.dependencies import get_db_session, get_current_settings, verify_local_access, verify_api_key
from apps.api.backtest_api import router as backtest_router

logger = setup_logger("APIServer")

app = FastAPI(title="TradeFlux API", version="2.6.0")
app.include_router(backtest_router)


# Readable 422s: a request that fails validation (e.g. a bot saved with 25x
# leverage) comes back as one sentence the dashboard can show as-is,
# instead of FastAPI's list of error objects.
_FIELD_LABELS = {
    "investment_amount": "Investment amount", "stop_loss_pct": "Stop loss %", "take_profit_pct": "Take profit %",
    "leverage": "Leverage", "grids": "Grids", "grid_lower": "Grid lower price", "grid_upper": "Grid upper price",
    "max_hold_minutes": "Max hold (minutes)", "trailing_stop_activation_pct": "Trailing stop activation %",
    "trailing_stop_distance_pct": "Trailing stop distance %",
}
_BOUND_WORDS = {"less_than_equal": ("le", "must be at most"), "greater_than_equal": ("ge", "must be at least"),
                "greater_than": ("gt", "must be more than"), "less_than": ("lt", "must be less than")}


def _readable_validation_error(err: dict) -> str:
    kind, ctx = err.get("type"), err.get("ctx") or {}
    if kind == "value_error":
        text = str(err.get("msg", "")).removeprefix("Value error, ")
        return text[:1].upper() + text[1:] + "."
    field = err["loc"][-1] if err.get("loc") else ""
    label = _FIELD_LABELS.get(field, str(field).replace("_", " ").capitalize())
    if kind in _BOUND_WORDS:
        key, words = _BOUND_WORDS[kind]
        bound = ctx.get(key)
        if isinstance(bound, float) and bound.is_integer():
            bound = int(bound)
        return f"{label} {words} {bound}."
    return f"{label}: {err.get('msg', 'invalid value')}."


@app.exception_handler(RequestValidationError)
async def _validation_error_handler(request, exc: RequestValidationError):
    return JSONResponse(status_code=422, content={"detail": " ".join(_readable_validation_error(e) for e in exc.errors())})

# --- MIDDLEWARE & CORS ---
ALLOWED_ORIGINS = [
    "http://localhost:8000",
    "http://127.0.0.1:8000",
    "http://localhost:3000",
    "http://127.0.0.1:3000",
    "null",                    # file:// origin when opening the HTML directly from disk
]

app.add_middleware(
    CORSMiddleware,
    allow_origins=ALLOWED_ORIGINS,
    allow_credentials=True,
    allow_methods=["GET", "POST", "PUT", "DELETE", "OPTIONS"],
    allow_headers=["Content-Type", "Authorization", "X-Requested-With", "X-API-Key"],
)
# Compressed responses: the dashboard page and its script are ~1 MB of text
# (a few hundred KB compressed), which matters over a phone connection.
app.add_middleware(GZipMiddleware, minimum_size=1024)
# Outermost: nothing is served without a dashboard login (apps/api/auth_gate.py).
app.add_middleware(AuthGate)
app.include_router(auth_router)

# apps/api/api_server.py -> apps/api -> apps -> project root.
PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
_RESTART_HELPER = str(PROJECT_ROOT / "scripts" / "restart_helper.py")

# --- GLOBAL CLIENTS ---
# Read-only uses (equity, reset-account checks). The emergency stop never
# touches orders from this process: it records a request the trading engine
# carries out (risk/emergency_events.py). A cancel-everything shortcut here
# used to strip every position's take-profit/stop-loss without closing
# anything whenever the engine wasn't running.
_rest_client = BinanceRestClient()

# --- BOT METADATA (identity/display fields live in the `bots` table --
# see database/models/bot.py -- so bots can be created/deleted from the
# dashboard instead of only by editing source code. status/pnl/trades are
# always computed fresh from the DB too, on every GET /api/bots.) ---
async def _load_bot_metadata(session: AsyncSession) -> list[dict]:
    result = await session.execute(text(
        "SELECT id, name, symbol, strategy_id, icon_str, badge_color FROM bots ORDER BY id"
    ))
    return [
        {
            "id":         row.id,
            "name":       row.name,
            "pair":       row.symbol,
            "strategy":   row.strategy_id,
            "iconStr":    row.icon_str,
            "badgeColor": row.badge_color,
        }
        for row in result.fetchall()
    ]

# Every strategy class trading_engine.py knows how to run, and the
# strategy-specific constructor kwargs a Create Bot request may override
# for it (validated against this whitelist so stray/garbage keys never
# reach a strategy constructor). Mirrors apps/worker/trading_engine.py's
# STRATEGY_CLASSES map -- kept here too since the API validates a create
# request without importing the worker's runtime dependencies.
_STRATEGY_PARAM_FIELDS = {
    "EMA_CROSS_V1":       {"fast_period", "slow_period"},
    "GRID_V1":            set(),  # grid_lower/upper/grids already live in bot_configs
    "SCALPER_PRO_V1":     {"rsi_period", "atr_period", "rsi_oversold", "rsi_overbought"},
    "BOLLINGER_V1":       {"period", "num_std"},
    "MACD_CROSS_V1":      {"fast_period", "slow_period", "signal_period"},
    "VWAP_REVERSION_V1":  {"deviation_pct"},
    "VWAP_SCALP_V1":      {
        "rsi_period", "atr_period", "deviation_atr_mult", "rsi_oversold",
        "rsi_overbought", "min_atr_pct", "target_pct", "stop_loss_atr_mult",
    },
    "VWAP_BOUNCE_V1":     {
        "timeframe_minutes", "rsi_period", "proximity_pct", "rsi_oversold",
        "rsi_overbought", "min_target_pct", "max_target_pct", "sl_beyond_wick_pct",
    },
    "ADX_TREND_V1":       {"adx_period", "adx_threshold"},
    "VOLUME_BREAKOUT_V1": {"lookback_period", "volume_sma_period", "volume_multiplier"},
    "ATR_BREAKOUT_V1":    {"channel_period", "atr_period", "atr_multiplier"},
    "CONFLUENCE_V1":      {
        "ema_period", "rsi_period", "adx_period", "adx_threshold",
        "macd_fast", "macd_slow", "macd_signal", "rsi_overbought", "rsi_oversold",
    },
    "GOAL_HUNTER_V1":     {
        "ema_period", "rsi_period", "adx_period", "adx_threshold",
        "macd_fast", "macd_slow", "macd_signal", "rsi_overbought", "rsi_oversold",
        "atr_period", "atr_stop_mult", "target_roi_pct", "min_risk_reward",
    },
    "GOAL_HUNTER_TRAILING_V1": {
        "ema_period", "rsi_period", "adx_period", "adx_threshold",
        "macd_fast", "macd_slow", "macd_signal", "rsi_overbought", "rsi_oversold",
        "atr_period", "atr_stop_mult", "target_roi_pct", "min_risk_reward",
    },
}

# --- PYDANTIC MODELS ---
def _check_grid_range(payload):
    """Grid bounds, when both are given, must be a real range."""
    if payload.grid_lower is not None and payload.grid_upper is not None and payload.grid_lower >= payload.grid_upper:
        raise ValueError("the grid's lower price must be below its upper price")
    return payload


class BotSettingsPayload(BaseModel):
    investment_amount: float = Field(gt=0, le=1_000_000)
    # Only GRID_V1 (and the grid-rail strategies) use these; other bots
    # store NULL, so a save must be able to keep it NULL.
    grid_lower: Optional[float] = Field(default=None, gt=0)
    grid_upper: Optional[float] = Field(default=None, gt=0)
    grids: int = Field(ge=2, le=500)
    stop_loss_pct: float = Field(gt=0, le=50)
    take_profit_pct: float = Field(gt=0, le=100)
    leverage: float = Field(ge=1, le=MAX_LEVERAGE)
    # None = no deadline (the default) -- a position can sit open until its
    # own SL/TP closes it. A value force-closes it at market once it's been
    # open this many minutes, regardless of whether either has triggered.
    max_hold_minutes: Optional[int] = Field(default=None, ge=1, le=10_080)
    # Off by default -- every position keeps its bracket at the original
    # fixed stop_loss_pct distance for its entire life. Once enabled, the
    # stop-loss ratchets tighter behind price once it's moved
    # trailing_stop_activation_pct in the position's favor, trailing by
    # trailing_stop_distance_pct from there -- see
    # TradingEngine._poll_trailing_stops. Ignored when stop_loss_enabled
    # is False (that's a Create-Bot-only setting, not editable here).
    trailing_stop_enabled: bool = False
    trailing_stop_activation_pct: float = Field(default=1.0, gt=0, le=100)
    trailing_stop_distance_pct: float = Field(default=0.5, gt=0, le=50)

    _grid_range = model_validator(mode="after")(lambda self: _check_grid_range(self))

# In-memory only (not DB-backed) -- reset to empty on every api_server.py
# restart. Rolling window of the most recent signals across all bots, for
# the dashboard's Live Signals feed and its sidebar badge count.
RECENT_SIGNALS = []
RECENT_SIGNALS_MAX = 100

class SignalPayload(BaseModel):
    symbol: str
    side: str
    strategy: str
    price: float
    confidence: float
    traded: bool = True

class BotActionRequest(BaseModel):
    action: str

class SignalConfidencePayload(BaseModel):
    # Fraction 0-1 (e.g. 0.80 = 80%). Strategies never emit below 0.5, so
    # anything under that would trade every signal anyway; capped at 1.0.
    value: float = Field(ge=0.5, le=1.0)

class AllowShortPositionsPayload(BaseModel):
    enabled: bool

class OrderExecutionPayload(BaseModel):
    # Each field optional: the Risk tab saves one control at a time.
    limit_entries_enabled: Optional[bool] = None
    limit_entry_timeout_minutes: Optional[float] = Field(default=None, ge=1, le=60)
    limit_take_profit_enabled: Optional[bool] = None

class LiveTestStartPayload(BaseModel):
    # The backtest run the live test is compared against (default: the
    # current one, else #19 -- limit orders, 25% cap, confidence 0.60).
    backtest_run_id: Optional[int] = Field(default=None, ge=1)

class ExposureCapPayload(BaseModel):
    enabled: Optional[bool] = None
    # % of the day's starting equity, BTC-weighted (risk/exposure_rules.py).
    cap_pct: Optional[float] = Field(default=None, ge=5, le=200)

# (lowest, highest) per Risk tab setting -- shared with the engine, which
# refuses entries while a saved value is outside them (risk/limits.py).
_CONCURRENT_RANGE, _AGGREGATE_RANGE, _DRAWDOWN_RANGE = (
    RISK_SETTING_BOUNDS[key][1:] for key in ("max_concurrent_positions", "max_aggregate_notional_pct", "max_daily_drawdown_pct")
)

class RiskLimitsPayload(BaseModel):
    # How many positions may be open across ALL bots at once
    # (RiskEngine.validate_portfolio_exposure) -- a new entry is blocked
    # once this many are already open, regardless of which bot/strategy
    # generated the signal. Bounded 1-100 to match the Risk tab's dial.
    max_concurrent_positions: int = Field(ge=_CONCURRENT_RANGE[0], le=_CONCURRENT_RANGE[1])
    # Fraction 0-1 (e.g. 0.05 = 5%) of tradeable capacity (equity_baseline
    # x leverage) that may be committed across all open positions combined
    # -- "how much margin to use" as a portfolio-wide ceiling, independent
    # of the per-order cap (MAX_NOTIONAL_PER_ORDER_PCT, not dashboard-
    # editable). Bounded 0.25-30% to match the Risk tab's dial.
    max_aggregate_notional_pct: float = Field(ge=_AGGREGATE_RANGE[0], le=_AGGREGATE_RANGE[1])
    # Fraction 0-1 (e.g. 0.05 = 5%) of the day's starting equity baseline
    # that may be lost before monitor_loop.py's _check_global_drawdown
    # trips the emergency kill switch and flattens every open position.
    # Bounded 1-30% to match the Risk tab's dial -- below 1% the switch
    # would trip on ordinary noise, above 30% it stops being an "emergency"
    # threshold. Until all three are saved, the engine opens no new
    # entries (risk/limits.py risk_settings_problem).
    max_daily_drawdown_pct: float = Field(ge=_DRAWDOWN_RANGE[0], le=_DRAWDOWN_RANGE[1])

class DynamicSizingPayload(BaseModel):
    enabled: bool

class ReservedMarginPayload(BaseModel):
    """Any subset: a reserve switched on/off, and/or the split (shares of
    the total, 0-0.40 each; Default keeps the rest, at least 0.20)."""
    reserve_1_enabled: Optional[bool] = None
    reserve_2_enabled: Optional[bool] = None
    reserve_3_enabled: Optional[bool] = None
    reserve_4_enabled: Optional[bool] = None
    reserve_1_share: Optional[float] = None
    reserve_2_share: Optional[float] = None
    reserve_3_share: Optional[float] = None
    reserve_4_share: Optional[float] = None

class LogMessage(BaseModel):
    level: str
    message: str

class NotePayload(BaseModel):
    title: str = Field(min_length=1, max_length=200)
    content: str = Field(min_length=1)

    @model_validator(mode="after")
    def _not_blank(self):
        if not self.title.strip():
            raise ValueError("Give the note a title.")
        if not self.content.strip():
            raise ValueError("Write a message for the note.")
        return self

class WatchlistAddPayload(BaseModel):
    symbol: str

class ClosePositionRequest(BaseModel):
    # None (or an absent body) = immediate market close. A value = a
    # reduce-only LIMIT order resting at that price instead.
    limit_price: float | None = None

class TakeProfitUpdatePayload(BaseModel):
    take_profit_price: float = Field(gt=0)

class StopLossUpdatePayload(BaseModel):
    stop_loss_price: float = Field(gt=0)

class CreateBotPayload(BaseModel):
    name:              Optional[str] = None
    symbol:            str
    strategy:          str
    investment_amount: float = Field(default=250.0, gt=0, le=1_000_000)
    stop_loss_pct:     float = Field(default=0.5, gt=0, le=50)
    stop_loss_enabled: bool  = True
    take_profit_pct:   float = Field(default=1.0, gt=0, le=100)
    leverage:           float = Field(default=5.0, ge=1, le=MAX_LEVERAGE)
    max_hold_minutes:  Optional[int] = Field(default=None, ge=1, le=10_080)
    # Only meaningful (and only editable from the Create Bot form) for
    # GRID_V1, where the grid range *is* the strategy; for SCALPER_PRO_V1
    # and BOLLINGER_V1, which also read grid_lower/upper as a trade-zone
    # safety gate, both are auto-sized from the live price instead if left
    # unset. Ignored entirely for EMA_CROSS_V1, which never reads them.
    grid_lower: Optional[float] = Field(default=None, gt=0)
    grid_upper: Optional[float] = Field(default=None, gt=0)
    grids:      int = Field(default=20, ge=2, le=500)
    # Strategy-specific constructor overrides -- whitelisted per strategy
    # in _STRATEGY_PARAM_FIELDS above (e.g. fast_period/slow_period for
    # EMA_CROSS_V1). Unknown keys for the chosen strategy are dropped
    # rather than rejected, so a stray field never fails bot creation.
    strategy_params: dict = Field(default_factory=dict)

    _grid_range = model_validator(mode="after")(lambda self: _check_grid_range(self))

# --- WEBSOCKET MANAGER (dashboard log console) ---
class LogConnectionManager:
    def __init__(self):
        self.active_connections: list[WebSocket] = []

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active_connections.append(websocket)

    def disconnect(self, websocket: WebSocket):
        if websocket in self.active_connections:
            self.active_connections.remove(websocket)

    async def broadcast(self, message: dict):
        for connection in self.active_connections:
            try:
                await connection.send_json(message)
            except Exception:
                pass

log_manager = LogConnectionManager()

# --- SHARED FLAG HELPER ---
async def _set_kill_switch_flag(session: AsyncSession, active: bool):
    """Write the kill switch state to the shared system_flags table."""
    await session.execute(text("""
        INSERT INTO system_flags (key, value)
        VALUES ('kill_switch_active', :val)
        ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value
    """), {"val": active})

# --- WEBSOCKET ENDPOINTS ---
@app.websocket("/ws/logs")
async def logs_websocket(websocket: WebSocket):
    await log_manager.connect(websocket)
    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        log_manager.disconnect(websocket)

@app.websocket("/ws/market")
async def market_data_websocket(websocket: WebSocket):
    await manager.connect(websocket)
    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        manager.disconnect(websocket)

# --- INTERNAL ROUTES (used by the trading engine worker only) ---
@app.post("/api/internal/tick", dependencies=[Depends(verify_local_access)])
async def receive_internal_tick(data: dict):
    await manager.broadcast({"type": "TICK", "data": data})
    return {"status": "broadcasted"}

@app.post("/api/internal/signal", dependencies=[Depends(verify_local_access)])
async def receive_internal_signal(payload: SignalPayload):
    import time
    tp_mult = 1.02 if payload.side == "BUY" else 0.98
    sl_mult = 0.99 if payload.side == "BUY" else 1.01
    signal_data = {
        "id":        int(time.time() * 1000),
        "symbol":    payload.symbol,
        "assetType": "Crypto",
        "time":      utcnow().strftime("%H:%M:%S"),
        "side":      payload.side.upper(),
        "entry":     f"${payload.price:,.4f}",
        # Display-only approximation for the "recent signals" feed — the
        # REAL TP/SL levels actually placed as bracket orders are computed
        # per-position from bot_configs by execution/oms/order_manager.py
        # and are what appears in /api/positions.
        "tp":        f"${payload.price * tp_mult:,.4f}",
        "sl":        f"${payload.price * sl_mult:,.4f}",
        "conf":      int(payload.confidence * 100),
        "strategy":  payload.strategy,
        "traded":    payload.traded,
    }
    RECENT_SIGNALS.insert(0, signal_data)
    if len(RECENT_SIGNALS) > RECENT_SIGNALS_MAX:
        RECENT_SIGNALS.pop()
    return {"status": "broadcasted"}

@app.get("/api/signals")
async def get_live_signals():
    return RECENT_SIGNALS

@app.post("/api/internal/log", dependencies=[Depends(verify_local_access)])
async def receive_internal_log(log: LogMessage):
    await log_manager.broadcast({
        "timestamp": utcnow().strftime("%H:%M:%S"),
        "level":     log.level.upper(),
        "message":   log.message,
    })
    return {"status": "broadcasted"}

# --- CUSTOM TICKER WATCHLIST ---
@app.get("/api/watchlist")
async def get_watchlist(session: AsyncSession = Depends(get_db_session)):
    """User-added symbols beyond the built-in ticker watchlist (BTC/ETH/SOL/BNB/XRP/DOGE/ADA/AVAX/LINK)."""
    repo = TradingRepository(session)
    return {"symbols": await repo.list_watchlist_symbols()}

@app.post("/api/watchlist", dependencies=[Depends(verify_api_key)])
async def add_watchlist_symbol(
    payload: WatchlistAddPayload,
    session: AsyncSession = Depends(get_db_session),
):
    symbol = payload.symbol.strip().upper()
    if not is_well_formed_symbol(symbol):
        raise HTTPException(status_code=400, detail=f"'{symbol}' doesn't look like a Binance USDT pair (e.g. MATICUSDT).")
    if not await symbol_exists_on_binance(symbol):
        raise HTTPException(status_code=400, detail=f"'{symbol}' isn't a recognized Binance Futures symbol.")

    repo = TradingRepository(session)
    await repo.add_watchlist_symbol(symbol)
    logger.info(f"Watchlist symbol added: {symbol}")
    return {"status": "success", "symbol": symbol}

@app.delete("/api/watchlist/{symbol}", dependencies=[Depends(verify_api_key)])
async def remove_watchlist_symbol(
    symbol: str,
    session: AsyncSession = Depends(get_db_session),
):
    repo = TradingRepository(session)
    await repo.remove_watchlist_symbol(symbol.strip().upper())
    logger.info(f"Watchlist symbol removed: {symbol.upper()}")
    return {"status": "success"}

# --- NOTES (free-form ideas/plans, global -- not tied to any bot/position) ---
def _serialize_note(note) -> dict:
    # Raw UTC ISO timestamps -- the Notes tab is the one place in this
    # dashboard that deliberately shows both UTC and IST side by side
    # (everywhere else just shows UTC), so both are computed client-side
    # from this single raw value rather than baking one zone in here.
    return {
        "id":         note.id,
        # None for notes written before titles existed (the page shows
        # their first line instead).
        "title":      note.title,
        "content":    note.content,
        "created_at": note.created_at.isoformat() + "Z",
        "updated_at": note.updated_at.isoformat() + "Z",
    }

@app.get("/api/notes")
async def list_notes(session: AsyncSession = Depends(get_db_session)):
    repo = TradingRepository(session)
    notes = await repo.list_notes()
    return [_serialize_note(n) for n in notes]

@app.post("/api/notes", dependencies=[Depends(verify_api_key)])
async def create_note(payload: NotePayload, session: AsyncSession = Depends(get_db_session)):
    repo = TradingRepository(session)
    note = await repo.create_note(payload.content.strip(), title=payload.title.strip())
    logger.info(f"Note created (id={note.id})")
    return _serialize_note(note)

@app.put("/api/notes/{note_id}", dependencies=[Depends(verify_api_key)])
async def update_note(note_id: int, payload: NotePayload, session: AsyncSession = Depends(get_db_session)):
    repo = TradingRepository(session)
    note = await repo.update_note(note_id, payload.content.strip(), title=payload.title.strip())
    if note is None:
        raise HTTPException(status_code=404, detail="Note not found")
    logger.info(f"Note updated (id={note_id})")
    return _serialize_note(note)

@app.delete("/api/notes/{note_id}", dependencies=[Depends(verify_api_key)])
async def delete_note(note_id: int, session: AsyncSession = Depends(get_db_session)):
    repo = TradingRepository(session)
    deleted = await repo.delete_note(note_id)
    if not deleted:
        raise HTTPException(status_code=404, detail="Note not found")
    logger.info(f"Note deleted (id={note_id})")
    return {"status": "success"}

# --- GOAL BOARD (150-day compounding profit-target tracker, global --
# not tied to any bot/position; the target amounts themselves are pure
# math and computed client-side, only which days are marked achieved
# lives here) ---
_GOAL_BOARD_MAX_DAY = 150

@app.get("/api/goal-board")
async def get_goal_board_progress(session: AsyncSession = Depends(get_db_session)):
    repo = TradingRepository(session)
    achieved_days = await repo.list_achieved_goal_days()
    return {"achieved_days": achieved_days}

# The Goal Board's trade tracker: closed trades netting at least this much
# after fees, counted toward GOAL_TRADES_TARGET.
GOAL_TRADE_MIN_PROFIT = 1.0
GOAL_TRADES_TARGET = 10_000
_GOAL_TRADES_SINCE_KEY = "goal_trades_since"


@app.get("/api/goal-board/trades")
async def get_goal_board_trades(session: AsyncSession = Depends(get_db_session)):
    """
    How many closed trades made at least GOAL_TRADE_MIN_PROFIT net of fees
    (realized P&L minus commission), out of GOAL_TRADES_TARGET -- counted
    from when the tracker started (recorded on its first read) or the last
    Reset Account, whichever is later: a reset starts the count over.
    """
    since_epoch = (await session.execute(text(
        "SELECT value FROM system_settings WHERE key = :k"), {"k": _GOAL_TRADES_SINCE_KEY})).scalar()
    if since_epoch is None:
        since_epoch = time.time()
        await session.execute(text("""
            INSERT INTO system_settings (key, value) VALUES (:k, :v) ON CONFLICT (key) DO NOTHING
        """), {"k": _GOAL_TRADES_SINCE_KEY, "v": since_epoch})
        await session.commit()
    reset_epoch = (await session.execute(text(
        "SELECT value FROM system_settings WHERE key = :k"), {"k": TradingRepository.LEDGER_RESET_KEY})).scalar()
    since = utcfromtimestamp(max(float(since_epoch), float(reset_epoch or 0)))
    now = utcnow()
    # Only the live positions table: a reset moves every earlier trade to
    # ledger_archive, and those all closed before the count restarted.
    row = (await session.execute(text("""
        WITH closed AS (
            SELECT closed_at, realized_pnl - COALESCE(commission_paid, 0) AS net
            FROM positions WHERE status = 'CLOSED'
        )
        SELECT COUNT(*) FILTER (WHERE net >= :min) AS hit,
               COUNT(*) FILTER (WHERE net >= :min AND closed_at >= :today) AS hit_today,
               COUNT(*) AS closed,
               MAX(closed_at) FILTER (WHERE net >= :min) AS last_hit
        FROM closed WHERE closed_at >= :since
    """), {"min": GOAL_TRADE_MIN_PROFIT, "since": since,
           "today": datetime(now.year, now.month, now.day)})).mappings().one()
    return {
        "count": int(row["hit"] or 0), "target": GOAL_TRADES_TARGET, "min_profit": GOAL_TRADE_MIN_PROFIT,
        "today": int(row["hit_today"] or 0), "closed": int(row["closed"] or 0),
        "last_at": row["last_hit"].isoformat() + "Z" if row["last_hit"] else None,
        "since": since.isoformat() + "Z",
    }


@app.post("/api/goal-board/{day}/achieve", dependencies=[Depends(verify_api_key)])
async def mark_goal_board_day_achieved(day: int, session: AsyncSession = Depends(get_db_session)):
    if not (1 <= day <= _GOAL_BOARD_MAX_DAY):
        raise HTTPException(status_code=400, detail=f"Day must be between 1 and {_GOAL_BOARD_MAX_DAY}.")
    repo = TradingRepository(session)
    await repo.mark_goal_day_achieved(day)
    return {"status": "success", "day": day}

@app.delete("/api/goal-board/{day}/achieve", dependencies=[Depends(verify_api_key)])
async def mark_goal_board_day_unachieved(day: int, session: AsyncSession = Depends(get_db_session)):
    repo = TradingRepository(session)
    await repo.mark_goal_day_unachieved(day)
    return {"status": "success", "day": day}

# --- LIFECYCLE ---
@app.on_event("startup")
async def startup_event():
    # startup_event is an event hook — Depends() cannot be used here,
    # so we open the session manually just for this initialisation step.
    cfg: Settings = get_current_settings()
    logger.info(f"Starting API Server on {cfg.API_HOST}:{cfg.API_PORT} | Mode: {cfg.TRADING_MODE}")
    await register_pid("api_server")
    if not cfg.INTERNAL_API_KEY:
        logger.warning(
            "INTERNAL_API_KEY is not set — every mutating dashboard endpoint "
            "(bot actions, settings, emergency stop/reset) will refuse requests "
            "until it is configured in .env."
        )

    async with AsyncSessionLocal() as session:
        try:
            await session.execute(text("""
                INSERT INTO system_flags (key, value)
                VALUES ('kill_switch_active', FALSE)
                ON CONFLICT (key) DO NOTHING
            """))
            await session.execute(text("""
                INSERT INTO system_flags (key, value)
                VALUES ('allow_short_positions', FALSE)
                ON CONFLICT (key) DO NOTHING
            """))
            await session.execute(text("""
                INSERT INTO system_flags (key, value)
                VALUES ('dynamic_sizing_enabled', FALSE)
                ON CONFLICT (key) DO NOTHING
            """))
            await session.execute(text("""
                INSERT INTO system_settings (key, value)
                VALUES ('min_signal_confidence', :val)
                ON CONFLICT (key) DO NOTHING
            """), {"val": cfg.MIN_SIGNAL_CONFIDENCE})
            bot_ids = (await session.execute(text("SELECT id FROM bots"))).scalars().all()
            for bot_id in bot_ids:
                await session.execute(text("""
                    INSERT INTO bot_status (bot_id, status, updated_at)
                    VALUES (:bot_id, 'Running', NOW())
                    ON CONFLICT (bot_id) DO NOTHING
                """), {"bot_id": bot_id})
            await session.commit()
        except Exception as e:
            logger.warning(f"Could not initialise system_flags/system_settings/bot_status rows: {e}")

# --- EXTERNAL API ROUTES (used by the React dashboard) ---
def _ago(seconds: float) -> str:
    return f"{seconds:.0f}s" if seconds < 90 else f"{seconds / 60:.0f} min" if seconds < 5400 else f"{seconds / 3600:.1f} h"


_DASHBOARD_PAGE = Path(__file__).resolve().parents[1] / "frontend" / "react-dashboard-light.html"
# The precompiled copy apps/frontend/build_dashboard.mjs writes (the Docker
# image builds it); without it the source page is served, compiling in the
# browser as when opened from disk.
_DASHBOARD_DIST = _DASHBOARD_PAGE.parent / "dist"


@app.get("/", include_in_schema=False)
async def dashboard_page():
    """The dashboard itself, so a browser only needs this server's address
    (in the cloud, reached over Tailscale) -- its API calls go to the same
    origin it was loaded from."""
    built = _DASHBOARD_DIST / "index.html"
    # no-cache: the page is small and names the current script file, so a
    # browser always picks up a new build (it still revalidates, not refetches).
    return FileResponse(built if built.is_file() else _DASHBOARD_PAGE, media_type="text/html",
                        headers={"Cache-Control": "no-cache"})


# The page's own files (coin list and categories for the symbol picker, coin
# icons), referenced relative to the page. Without this they 404 whenever
# the page is served from here rather than opened from disk.
app.mount("/assets", StaticFiles(directory=_DASHBOARD_PAGE.parent / "assets"), name="dashboard-assets")
# The compiled script (dist/dashboard.<hash>.js). check_dir=False: the folder
# only exists where the build ran.
app.mount("/dist", StaticFiles(directory=_DASHBOARD_DIST, check_dir=False), name="dashboard-dist")


@app.get("/api/health")
async def health_check(
    session: AsyncSession = Depends(get_db_session),
    cfg:     Settings     = Depends(get_current_settings),
):
    """
    The header's status: flags, market data age, and `problems` -- one
    plain-language line for everything that stops the bot trading (or
    trading safely): database, engine and monitor heartbeats, the Binance
    fill stream, reconciliation, and account settings. The header turns red
    while the list isn't empty.
    """
    db_flag = False
    position_mismatch = False
    problems: list[dict] = []
    db_ok = True
    try:
        result = await session.execute(
            text("SELECT key, value FROM system_flags WHERE key IN ('kill_switch_active', 'position_mismatch_detected')")
        )
        flags = {row[0]: bool(row[1]) for row in result.fetchall()}
        db_flag = flags.get("kill_switch_active", db_flag)
        position_mismatch = flags.get("position_mismatch_detected", False)
    except Exception as e:
        db_ok = False
        logger.error(f"Health check: database unreachable: {e}")
        problems.append({"key": "database", "text": "The database isn't reachable. The bot can't trade until it's back (is Docker running?)."})

    # None (no tick ever recorded) is reported as-is rather than
    # collapsed to 0/omitted -- the dashboard treats that the same as a
    # very stale reading (nothing to trust yet), not as "just started
    # ticking a moment ago".
    market_data_age_seconds = None
    heartbeat_ages: dict = {}
    uptimes: dict = {}
    stream_connected = None
    binance_latency_ms = None
    reconcile_age = None
    if db_ok:
        try:
            market_data_age_seconds = await TradingRepository(session).get_market_data_age_seconds()
            heartbeat_rows = (await session.execute(text(
                "SELECT process_name, EXTRACT(EPOCH FROM (NOW() - updated_at)), EXTRACT(EPOCH FROM (NOW() - started_at)) "
                "FROM process_heartbeats"
            ))).fetchall()
            heartbeat_ages = {r[0]: float(r[1]) for r in heartbeat_rows}
            uptimes = {r[0]: float(r[2]) for r in heartbeat_rows if r[2] is not None}
            health = (await session.execute(text(
                "SELECT user_stream_connected, last_broker_reconcile_at, account_problems, binance_latency_ms, updated_at "
                "FROM engine_health WHERE id = 1"
            ))).mappings().fetchone()
        except Exception as e:
            logger.error(f"Health check failed to read process health: {e}")
            health = None

        for name, label, consequence in (
            ("trading_engine", "The trading engine", "No trades are being opened or managed."),
            ("monitor_loop", "The monitor", "The daily loss limit isn't being checked."),
        ):
            age = heartbeat_ages.get(name)
            if age is None or age > _ENGINE_STALE_SECONDS:
                last = f" (last heartbeat {_ago(age)} ago)" if age is not None else ""
                problems.append({"key": name, "text": f"{label} isn't running{last}. {consequence}"})

        # The backtest worker only matters when a backtest is waiting for it.
        worker_age = heartbeat_ages.get("backtest_worker")
        if worker_age is None or worker_age > _ENGINE_STALE_SECONDS:
            try:
                waiting = (await session.execute(text(
                    "SELECT COUNT(*) FROM backtest_runs WHERE status IN ('queued', 'running')"
                ))).scalar()
            except Exception:
                waiting = 0
            if waiting:
                problems.append({"key": "backtest_worker", "text": f"The backtest worker isn't running, so {waiting} "
                                 f"backtest{'s are' if waiting != 1 else ' is'} waiting. Trading isn't affected."})

        engine_up = heartbeat_ages.get("trading_engine", 1e9) <= _ENGINE_STALE_SECONDS
        if engine_up and health is not None and (_age_seconds(health["updated_at"]) or 1e9) <= _ENGINE_STALE_SECONDS:
            stream_connected = health["user_stream_connected"]
            binance_latency_ms = health["binance_latency_ms"]
            if stream_connected is False:
                problems.append({"key": "user_stream", "text": "The Binance fill stream is disconnected. Fills are only picked up by reconciliation until it reconnects."})
            reconcile_age = _age_seconds(health["last_broker_reconcile_at"])
            # A just-started engine hasn't reconciled yet (warm-up, then its
            # first pass 30 s later) -- not a problem until that's overdue.
            starting_up = reconcile_age is None and uptimes.get("trading_engine", 0) < _ENGINE_STARTUP_GRACE_SECONDS
            if not starting_up and (reconcile_age is None or reconcile_age > _RECONCILE_STALE_SECONDS):
                when = f"for {_ago(reconcile_age)}" if reconcile_age is not None else "since the engine started"
                problems.append({"key": "reconcile", "text": f"Orders haven't been reconciled with Binance {when}."})
            problems.extend(health["account_problems"] or [])

        # A stop / close-all / resume the engine isn't carrying out -- shown
        # whether or not the engine looks up (the monitor alerts on it too).
        # And the drawdown-from-peak limit, while it blocks entries, and a
        # margin ratio the monitor read (in the last 5 minutes) as high.
        try:
            margin = dict((await session.execute(text(
                "SELECT key, value FROM system_settings WHERE key IN ('margin_ratio', 'margin_ratio_at')"
            ))).fetchall())
            fresh = margin.get("margin_ratio_at") and time.time() - margin["margin_ratio_at"] <= 300
            if fresh and margin.get("margin_ratio") is not None and margin_level(margin["margin_ratio"]):
                problems.append({"key": "margin_ratio", "text": (
                    f"Margin ratio is {margin['margin_ratio']:.0%} -- Binance liquidates at 100%. "
                    f"Close positions or add margin."
                )})
            peak_state = await peak_drawdown.read_state(session)
            if peak_state["breached"]:
                problems.append({"key": "peak_drawdown", "text": (
                    f"Equity hit the {peak_state['limit'] * 100:g}% drawdown-from-peak limit. "
                    f"New entries are blocked until you reset it on the Risk tab."
                )})
            now = utcnow()
            for event in await emergency_events.open_events(session):
                found = emergency_events.request_problem(event, now)
                if found is not None:
                    problems.append({"key": f"emergency_{found[0]}", "text": found[1]})
        except Exception as e:
            logger.error(f"Health check failed to read emergency requests: {e}")

    return {
        "status":                   "ok" if not problems else "degraded",
        "kill_switch_active":       db_flag,
        "position_mismatch_active": position_mismatch,
        "version":                  app.version,
        "trading_mode":             cfg.TRADING_MODE,
        "environment":              "testnet" if cfg.BINANCE_TESTNET else "production",
        "market_data_age_seconds":  market_data_age_seconds,
        "db_ok":                    db_ok,
        "engine_heartbeat_age":     heartbeat_ages.get("trading_engine"),
        "monitor_heartbeat_age":    heartbeat_ages.get("monitor_loop"),
        "backtest_worker_heartbeat_age": heartbeat_ages.get("backtest_worker"),
        "user_stream_connected":    stream_connected,
        # Bot-to-Binance round trip (ms) while the engine is up; None otherwise.
        "binance_latency_ms":       binance_latency_ms,
        "reconcile_age_seconds":    reconcile_age,
        "problems":                 problems,
    }

@app.get("/api/bots")
async def get_active_bots(session: AsyncSession = Depends(get_db_session)):
    """
    Merges static display metadata with live status (bot_status table —
    the same table the trading engine polls) and real performance figures
    computed from the position ledger. Previously pnl/winRate/trades were
    hardcoded literals that never changed no matter what the bot actually
    did, and status lived only in this process's memory (reset to
    "Running" on every API restart) instead of the shared DB table.
    """
    status_rows = (await session.execute(text("SELECT bot_id, status, updated_at FROM bot_status"))).fetchall()
    status_by_bot = {row.bot_id: row.status for row in status_rows}
    # bot_status.updated_at only moves on an actual status transition (a
    # start/pause/stop action), never touched by routine polling -- so it's
    # exactly "since this bot's current status began," not just noise.
    status_since_by_bot = {row.bot_id: row.updated_at for row in status_rows}

    perf_rows = await session.execute(text("""
        SELECT
            bot_id,
            COUNT(*) FILTER (WHERE status = 'CLOSED') AS closed_trades,
            COUNT(*) FILTER (WHERE status = 'CLOSED' AND realized_pnl > 0) AS wins,
            COALESCE(SUM(realized_pnl) FILTER (WHERE status = 'CLOSED'), 0) AS total_pnl
        FROM positions
        GROUP BY bot_id
    """))
    perf_by_bot = {row.bot_id: row for row in perf_rows}

    bot_metadata = await _load_bot_metadata(session)
    bots = []
    for meta in bot_metadata:
        bot_id = meta["id"]
        perf = perf_by_bot.get(bot_id)
        total_pnl = float(perf.total_pnl) if perf else 0.0
        closed_trades = int(perf.closed_trades) if perf else 0
        wins = int(perf.wins) if perf else 0
        win_rate = (wins / closed_trades * 100) if closed_trades else 0.0

        status_since = status_since_by_bot.get(bot_id)

        bots.append({
            **meta,
            "status":      status_by_bot.get(bot_id, "Running"),
            # ISO UTC -- the client computes and live-formats the elapsed
            # duration itself (same convention as every other raw
            # timestamp this API sends), rather than a string baked here
            # that would go stale between polls.
            "statusSince": (status_since.isoformat() + "Z") if status_since else None,
            "pnl":       f"{'+' if total_pnl >= 0 else '-'}${abs(total_pnl):,.2f}",
            "pnlColor":  "text-emerald-500" if total_pnl > 0 else ("text-red-500" if total_pnl < 0 else "text-slate-500"),
            "winRate":   f"{win_rate:.1f}%",
            "trades":    closed_trades,
            "perf":      round(win_rate),
            "barColor":  "bg-emerald-500" if total_pnl >= 0 else "bg-red-500",
        })
    return bots

# Auto-generated display metadata for a bot created from the dashboard --
# same conventions used when the top-20/top-50 rosters were added:
# name = "<strategy label> <symbol base>", icon = symbol's first letter,
# badge color cycles through a fixed palette so no two consecutive
# creations look identical.
_STRATEGY_NAME_PREFIX = {
    "EMA_CROSS_V1":       "EMA Trend",
    "GRID_V1":            "Grid Trader",
    "SCALPER_PRO_V1":     "Scalper",
    "BOLLINGER_V1":       "Bollinger",
    "MACD_CROSS_V1":      "MACD Cross",
    "VWAP_REVERSION_V1":  "VWAP Reversion",
    "VWAP_SCALP_V1":      "VWAP Scalp",
    "VWAP_BOUNCE_V1":     "VWAP Bounce",
    "ADX_TREND_V1":       "ADX Trend",
    "VOLUME_BREAKOUT_V1": "Volume Breakout",
    "ATR_BREAKOUT_V1":    "ATR Breakout",
    "CONFLUENCE_V1":      "Confluence",
    "GOAL_HUNTER_V1":     "Goal Hunter",
    "GOAL_HUNTER_TRAILING_V1": "Goal Hunter - Trailing Stop-Loss",
}
_BADGE_PALETTE = [
    "bg-fuchsia-500", "bg-lime-600", "bg-rose-500", "bg-violet-600",
    "bg-amber-600", "bg-cyan-500", "bg-emerald-500", "bg-pink-600",
    "bg-indigo-600", "bg-orange-500", "bg-teal-600", "bg-sky-600",
]

@app.post("/api/bots", dependencies=[Depends(verify_api_key)])
async def create_bot(
    payload: CreateBotPayload,
    session: AsyncSession = Depends(get_db_session),
):
    strategy_id = payload.strategy.strip().upper()
    if strategy_id not in _STRATEGY_PARAM_FIELDS:
        raise HTTPException(
            status_code=400,
            detail=f"Unknown strategy '{payload.strategy}'. Must be one of {sorted(_STRATEGY_PARAM_FIELDS)}.",
        )

    symbol = payload.symbol.strip().upper()
    if not is_well_formed_symbol(symbol):
        raise HTTPException(status_code=400, detail=f"'{symbol}' doesn't look like a Binance USDT/USDC pair (e.g. ARBUSDC).")
    live_price = await get_live_price(symbol)
    if live_price is None:
        raise HTTPException(status_code=400, detail=f"'{symbol}' isn't a recognized Binance Futures symbol.")

    repo = TradingRepository(session)
    existing = await repo.get_bot_by_symbol(symbol)
    if existing is not None:
        # One bot per symbol, regardless of strategy -- Binance holds a
        # single net position per symbol in one-way mode, but this engine's
        # position tracking is keyed by (bot_id, symbol), so a second bot
        # on the same symbol would silently fight the first one over the
        # same real exchange position instead of getting its own.
        raise HTTPException(
            status_code=409,
            detail=f"{symbol} already has a bot: '{existing.name}' ({existing.strategy_id}). "
                   f"Delete or repurpose it before creating another bot on the same symbol.",
        )

    # GRID_V1 uses grid_lower/upper as its actual trading range -- honor
    # a user-supplied value there. SCALPER_PRO_V1/BOLLINGER_V1/
    # VWAP_REVERSION_V1/VWAP_SCALP_V1/VWAP_BOUNCE_V1 only use it as a wide
    # "halt if price breaks out of this zone" safety rail (not exposed on
    # the Create Bot form), so always auto-size theirs from the live
    # price. Every other strategy never reads either field.
    grid_lower, grid_upper = payload.grid_lower, payload.grid_upper
    if strategy_id in ("GRID_V1", "SCALPER_PRO_V1", "BOLLINGER_V1", "VWAP_REVERSION_V1", "VWAP_SCALP_V1", "VWAP_BOUNCE_V1") and (grid_lower is None or grid_upper is None):
        band = 0.20 if strategy_id == "GRID_V1" else 0.30
        grid_lower, grid_upper = live_price * (1 - band), live_price * (1 + band)

    allowed_params = _STRATEGY_PARAM_FIELDS[strategy_id]
    strategy_params = {k: v for k, v in payload.strategy_params.items() if k in allowed_params}

    symbol_base = symbol.replace("1000", "").replace("USDC", "").replace("USDT", "")
    name = payload.name.strip() if payload.name and payload.name.strip() else f"{_STRATEGY_NAME_PREFIX[strategy_id]} {symbol_base}"
    icon_str = symbol_base[:1] or "?"
    badge_color = _BADGE_PALETTE[hash(symbol) % len(_BADGE_PALETTE)]

    try:
        bot = await repo.create_bot(
            name=name, symbol=symbol, strategy_id=strategy_id,
            icon_str=icon_str, badge_color=badge_color,
            strategy_params=strategy_params or None,
        )
    except IntegrityError:
        # Another request created a bot on this coin a moment ago (the
        # database's one-bot-per-coin index caught it).
        await session.rollback()
        raise HTTPException(status_code=409, detail=f"{symbol} already has a bot.")

    # GOAL_HUNTER_TRAILING_V1's whole design point is letting a winner run
    # via a ratcheting stop-loss instead of GoalHunterStrategy's fixed ROI
    # target (see strategies/goal_hunter_trailing_strategy.py) -- force
    # trailing_stop_enabled on at creation so it works out of the box,
    # rather than silently doing nothing until the user finds the toggle
    # in Bot Settings. It's inert unless stop_loss_enabled is also True
    # (the trailing ratchet needs the position's current stop-loss as its
    # baseline -- see TradingEngine._poll_trailing_stops), which the
    # Create Bot form already defaults to True.
    trailing_stop_enabled = strategy_id == "GOAL_HUNTER_TRAILING_V1"

    await session.execute(text("""
        INSERT INTO bot_configs
            (bot_id, investment_amount, grid_lower, grid_upper, grids,
             stop_loss_pct, stop_loss_enabled, take_profit_pct, auto_compound, leverage, max_hold_minutes,
             trailing_stop_enabled, trailing_stop_activation_pct, trailing_stop_distance_pct)
        VALUES (:id, :inv, :gl, :gu, :g, :sl, :sle, :tp, FALSE, :lev, :mhm, :tse, :tsa, :tsd)
    """), {
        "id": bot.id, "inv": payload.investment_amount,
        "gl": grid_lower, "gu": grid_upper, "g": payload.grids,
        "sl": payload.stop_loss_pct, "sle": payload.stop_loss_enabled, "tp": payload.take_profit_pct,
        "lev": payload.leverage,
        "mhm": payload.max_hold_minutes,
        "tse": trailing_stop_enabled, "tsa": 1.0, "tsd": 0.5,
    })
    # New bots start Paused, never Running -- a newly created bot's
    # settings haven't been reviewed yet, so nothing should trade until
    # the user explicitly hits Start (same reasoning as every other
    # action here going through bot_status rather than an implicit default).
    await session.execute(text("""
        INSERT INTO bot_status (bot_id, status, updated_at)
        VALUES (:bot_id, 'Paused', NOW())
        ON CONFLICT (bot_id) DO NOTHING
    """), {"bot_id": bot.id})
    await session.commit()

    logger.info(f"Bot created (id={bot.id}, name={name}, symbol={symbol}, strategy={strategy_id})")
    return {
        "id": bot.id, "name": name, "pair": symbol, "strategy": strategy_id,
        "iconStr": icon_str, "badgeColor": badge_color, "status": "Paused",
        "message": "Bot created and Paused. Restart the trading engine to load it, then Start it from Bot Center.",
    }

@app.delete("/api/bots/{bot_id}", dependencies=[Depends(verify_api_key)])
async def delete_bot(
    bot_id:  int,
    session: AsyncSession = Depends(get_db_session),
):
    repo = TradingRepository(session)
    bot = await repo.get_bot(bot_id)
    if bot is None:
        raise HTTPException(status_code=404, detail="Bot not found")
    if await repo.has_open_position(bot_id):
        raise HTTPException(
            status_code=409,
            detail=f"{bot.name} has an open position — close it before deleting this bot.",
        )
    await repo.delete_bot(bot_id)
    logger.info(f"Bot deleted (id={bot_id}, name={bot.name})")
    return {"status": "success", "message": "Bot deleted. Restart the trading engine to stop it from loading this bot on next boot."}

@app.delete("/api/bots", dependencies=[Depends(verify_api_key)])
async def delete_all_bots(session: AsyncSession = Depends(get_db_session)):
    """
    Bulk version of DELETE /api/bots/{bot_id} -- same per-bot safety
    check (a bot with an open position is skipped, never deleted out
    from under a live trade), just looped across every bot instead of
    one. Reports exactly which bots were deleted vs skipped-and-why so
    the caller isn't left guessing why the count doesn't match.
    """
    repo = TradingRepository(session)
    rows = (await session.execute(text("SELECT id, name FROM bots ORDER BY id"))).fetchall()

    deleted, skipped = [], []
    for row in rows:
        if await repo.has_open_position(row.id):
            skipped.append({"id": row.id, "name": row.name, "reason": "has an open position"})
            continue
        await repo.delete_bot(row.id)
        deleted.append({"id": row.id, "name": row.name})

    logger.info(f"Delete-all-bots: {len(deleted)} deleted, {len(skipped)} skipped (open positions).")
    return {
        "status":  "success",
        "deleted": deleted,
        "skipped": skipped,
        "message": f"{len(deleted)} bot(s) deleted"
                   + (f", {len(skipped)} skipped (open positions)" if skipped else "")
                   + ". Restart the trading engine to stop deleted bots from loading on next boot.",
    }

# Human-readable description of what each real strategy actually does —
# shown under its name on the Strategies tab. Not marketing copy: matches
# the docstring of the corresponding class in strategies/.
_STRATEGY_DESCRIPTIONS = {
    "EMA_CROSS_V1":       "Trend Following (EMA Crossover)",
    "GRID_V1":            "Grid-Bounded Mean Reversion",
    "SCALPER_PRO_V1":     "Micro Scalping (RSI + ATR)",
    "BOLLINGER_V1":       "Band Mean Reversion (Bollinger)",
    "MACD_CROSS_V1":      "Trend Following (MACD Crossover)",
    "VWAP_REVERSION_V1":  "Intraday Mean Reversion (VWAP)",
    "VWAP_SCALP_V1":      "Fixed-Target Scalp (VWAP + ATR + RSI)",
    "VWAP_BOUNCE_V1":     "VWAP Support/Resistance Bounce (5m/15m)",
    "ADX_TREND_V1":       "Trend Strength Filter (ADX + DI Cross)",
    "VOLUME_BREAKOUT_V1": "Volume-Confirmed Breakout",
    "ATR_BREAKOUT_V1":    "Volatility Breakout (Donchian + ATR)",
    "CONFLUENCE_V1":      "Multi-Indicator Confluence (EMA + MACD + ADX + RSI)",
    "GOAL_HUNTER_V1":     "Leveraged Fixed-ROI Target (Confluence Entry + ATR Stop)",
    "GOAL_HUNTER_TRAILING_V1": "Confluence Entry + ATR Stop + Trailing Stop-Loss (No Fixed Target)",
}

@app.get("/api/bots/summary")
async def get_bots_summary(session: AsyncSession = Depends(get_db_session)):
    """
    Real numbers for the Bot Center header cards. These were previously
    hardcoded literals claiming 12 total bots, a fixed 24h profit, a fixed
    win rate, and a fixed active-trades/volume figure that never changed
    regardless of what the bots actually did.
    """
    status_rows = await session.execute(text("SELECT bot_id, status FROM bot_status"))
    status_by_bot = {row.bot_id: row.status for row in status_rows}

    bot_metadata = await _load_bot_metadata(session)
    active_count = paused_count = stopped_count = 0
    # Per-strategy rollup for Bot Center's "Strategies" strip (what used to
    # be the separate Strategies tab).
    by_strategy: dict = {}
    for meta in bot_metadata:
        status = status_by_bot.get(meta["id"], "Running")
        row = by_strategy.setdefault(meta["strategy"], {
            "strategy_id": meta["strategy"],
            "name": _STRATEGY_NAME_PREFIX.get(meta["strategy"], meta["strategy"]),
            "total": 0, "running": 0, "paused": 0, "stopped": 0, "open_positions": 0,
        })
        row["total"] += 1
        if status == "Running":
            active_count += 1
            row["running"] += 1
        elif status == "Paused":
            paused_count += 1
            row["paused"] += 1
        else:
            stopped_count += 1
            row["stopped"] += 1
    for strategy_id, n in (await session.execute(text(
        "SELECT strategy_id, COUNT(*) FROM positions WHERE status = 'OPEN' GROUP BY strategy_id"
    ))).fetchall():
        if strategy_id in by_strategy:
            by_strategy[strategy_id]["open_positions"] = int(n)

    perf_24h_rows = (await session.execute(text("""
        SELECT bot_id, COALESCE(SUM(realized_pnl), 0) AS pnl_24h
        FROM positions
        WHERE status = 'CLOSED' AND closed_at >= NOW() - INTERVAL '24 hours'
        GROUP BY bot_id
    """))).mappings().fetchall()
    pnl_24h_by_bot = {row["bot_id"]: float(row["pnl_24h"]) for row in perf_24h_rows}
    total_profit_24h = sum(pnl_24h_by_bot.values())

    best_bot_name = None
    best_bot_pnl_24h = 0.0
    if pnl_24h_by_bot:
        best_bot_id, best_bot_pnl_24h = max(pnl_24h_by_bot.items(), key=lambda kv: kv[1])
        best_bot_name = next((m["name"] for m in bot_metadata if m["id"] == best_bot_id), None)

    agg_rows = (await session.execute(text("""
        SELECT
            COUNT(*) FILTER (WHERE status = 'CLOSED') AS closed_trades,
            COUNT(*) FILTER (WHERE status = 'CLOSED' AND realized_pnl > 0) AS wins,
            COUNT(*) FILTER (WHERE status = 'OPEN') AS open_positions
        FROM positions
    """))).mappings().fetchone()
    closed_trades = int(agg_rows["closed_trades"] or 0)
    wins = int(agg_rows["wins"] or 0)
    win_rate_pct = (wins / closed_trades * 100) if closed_trades else 0.0
    active_trades = int(agg_rows["open_positions"] or 0)

    total_volume = float((await session.execute(text("""
        SELECT COALESCE(SUM(COALESCE(avg_fill_price, price) * COALESCE(filled_quantity, quantity)), 0)
        FROM order_executions WHERE status = 'FILLED'
    """))).scalar() or 0.0)

    return {
        "total_bots":        len(bot_metadata),
        "active_count":      active_count,
        "paused_count":      paused_count,
        "stopped_count":     stopped_count,
        "profit_24h_total":  round(total_profit_24h, 2),
        "best_bot_name":     best_bot_name,
        "best_bot_pnl_24h":  round(best_bot_pnl_24h, 2),
        "win_rate_pct":      round(win_rate_pct, 1),
        "active_trades":     active_trades,
        "total_volume":      round(total_volume, 2),
        "strategies":        sorted(by_strategy.values(), key=lambda r: (-r["running"], -r["total"], r["name"])),
    }

@app.post("/api/bots/bulk-action", dependencies=[Depends(verify_api_key)])
async def manage_all_bots(request: BotActionRequest, session: AsyncSession = Depends(get_db_session)):
    """
    Bot Center's Run all / Pause all. "start" runs every bot that isn't
    running (paused or stopped); "pause" pauses every running bot and
    leaves stopped ones stopped. Same bot_status rows as the per-bot action,
    so the trading engine picks it up within 10 s (_poll_bot_commands).
    A paused bot opens no new trades; its open positions and their
    take-profits stay.
    """
    if request.action not in ("start", "pause"):
        raise HTTPException(status_code=400, detail="Invalid action. Must be 'start' or 'pause'.")
    if request.action == "start" and await kill_switch_is_active():
        raise HTTPException(status_code=403, detail="New entries are stopped. Resume trading before starting bots.")
    new_status = "Running" if request.action == "start" else "Paused"
    # A bot with no bot_status row is shown as Running (GET /api/bots), so
    # it's paused here too, and given a row when started.
    which = ("s.status IS DISTINCT FROM 'Running'" if request.action == "start"
             else "COALESCE(s.status, 'Running') = 'Running'")
    changed = (await session.execute(text(f"""
        INSERT INTO bot_status (bot_id, status, updated_at)
        SELECT b.id, :status, NOW() FROM bots b LEFT JOIN bot_status s ON s.bot_id = b.id
        WHERE {which}
        ON CONFLICT (bot_id) DO UPDATE SET status = EXCLUDED.status, updated_at = EXCLUDED.updated_at
        RETURNING bot_id
    """), {"status": new_status})).scalars().all()
    await session.commit()
    logger.info(f"[BOTS] {request.action} all: {len(changed)} bot(s) now {new_status}.")
    return {"status": "success", "new_state": new_status, "changed": len(changed), "bot_ids": sorted(changed)}


@app.post("/api/bots/{bot_id}/action", dependencies=[Depends(verify_api_key)])
async def manage_bot(
    bot_id:  int,
    request: BotActionRequest,
    session: AsyncSession = Depends(get_db_session),
):
    valid_actions = ["start", "pause", "stop"]
    if request.action not in valid_actions:
        raise HTTPException(status_code=400, detail=f"Invalid action. Must be one of {valid_actions}")
    if request.action == "start" and await kill_switch_is_active():
        raise HTTPException(status_code=403, detail="New entries are stopped. Resume trading before starting a bot.")
    bot_exists = (await session.execute(text("SELECT 1 FROM bots WHERE id = :bot_id"), {"bot_id": bot_id})).first()
    if not bot_exists:
        return {"status": "error", "message": "Bot not found"}

    status_map = {"start": "Running", "pause": "Paused", "stop": "Stopped"}
    new_status = status_map[request.action]

    # bot_status is the single source of truth for a bot's run-state —
    # the trading engine's _poll_bot_commands() reads this same table,
    # and GET /api/bots reads it too, so there is no separate in-memory
    # copy left to drift out of sync on an API process restart.
    await session.execute(text("""
        INSERT INTO bot_status (bot_id, status, updated_at)
        VALUES (:bot_id, :status, NOW())
        ON CONFLICT (bot_id) DO UPDATE
            SET status     = EXCLUDED.status,
                updated_at = EXCLUDED.updated_at
    """), {"bot_id": bot_id, "status": new_status})
    await session.commit()

    return {"status": "success", "new_state": new_status}

@app.get("/api/bots/{bot_id}/settings")
async def get_bot_settings(
    bot_id:  int,
    session: AsyncSession = Depends(get_db_session),
):
    """
    Returns the saved configuration for a bot so the settings drawer can
    pre-populate its fields. Falls back to sane defaults when no row exists yet.
    """
    defaults = {
        "bot_id":            bot_id,
        "investment_amount": 10000.0,
        "grid_lower":        25000.0,
        "grid_upper":        45000.0,
        "grids":             20,
        "stop_loss_pct":     5.0,
        "take_profit_pct":   10.0,
        "leverage":          5.0,
        "max_hold_minutes":  None,
        "trailing_stop_enabled": False,
        "trailing_stop_activation_pct": 1.0,
        "trailing_stop_distance_pct": 0.5,
    }

    try:
        result = await session.execute(
            text("SELECT * FROM bot_configs WHERE bot_id = :bot_id"),
            {"bot_id": bot_id},
        )
        row = result.mappings().fetchone()
        if row:
            # auto_compound: a removed setting, still a column -- nothing reads it.
            return {k: v for k, v in dict(row).items() if k != "auto_compound"}
    except Exception as e:
        logger.error(f"Failed to fetch settings for bot {bot_id}: {e}")

    return defaults

@app.post("/api/bots/{bot_id}/settings", dependencies=[Depends(verify_api_key)])
async def update_bot_settings(
    bot_id:  int,
    payload: BotSettingsPayload,
    session: AsyncSession = Depends(get_db_session),
    cfg:     Settings     = Depends(get_current_settings),
):
    await session.execute(text("""
        INSERT INTO bot_configs
            (bot_id, investment_amount, grid_lower, grid_upper, grids,
             stop_loss_pct, take_profit_pct, leverage, max_hold_minutes,
             trailing_stop_enabled, trailing_stop_activation_pct, trailing_stop_distance_pct)
        VALUES (:id, :inv, :gl, :gu, :g, :sl, :tp, :lev, :mhm, :tse, :tsa, :tsd)
        ON CONFLICT (bot_id) DO UPDATE SET
            investment_amount = EXCLUDED.investment_amount,
            grid_lower        = EXCLUDED.grid_lower,
            grid_upper        = EXCLUDED.grid_upper,
            grids             = EXCLUDED.grids,
            stop_loss_pct     = EXCLUDED.stop_loss_pct,
            take_profit_pct   = EXCLUDED.take_profit_pct,
            leverage          = EXCLUDED.leverage,
            max_hold_minutes  = EXCLUDED.max_hold_minutes,
            trailing_stop_enabled        = EXCLUDED.trailing_stop_enabled,
            trailing_stop_activation_pct = EXCLUDED.trailing_stop_activation_pct,
            trailing_stop_distance_pct   = EXCLUDED.trailing_stop_distance_pct
    """), {
        "id": bot_id, "inv": payload.investment_amount,
        "gl": payload.grid_lower,  "gu": payload.grid_upper,
        "g":  payload.grids,       "sl": payload.stop_loss_pct,
        "tp": payload.take_profit_pct,
        "lev": payload.leverage, "mhm": payload.max_hold_minutes,
        "tse": payload.trailing_stop_enabled,
        "tsa": payload.trailing_stop_activation_pct,
        "tsd": payload.trailing_stop_distance_pct,
    })
    await session.commit()

    # Previously this saved leverage was purely local -- nothing ever told
    # Binance about it, so the exchange kept using whatever leverage it
    # already had configured (or its own default) for that symbol,
    # completely disconnected from what the dashboard showed or let you
    # set. Actually apply it now, in live mode. Best-effort: a rejected
    # leverage change (e.g. Binance restricts changes in some states)
    # shouldn't fail the settings save itself, since the local config is
    # still valid -- surfaced back to the caller instead of raised.
    leverage_applied_live = None
    leverage_error = None
    if cfg.TRADING_MODE == "live":
        bot_symbol = (await session.execute(text("SELECT symbol FROM bots WHERE id = :bot_id"), {"bot_id": bot_id})).scalar()
        if bot_symbol:
            try:
                await _rest_client.set_leverage(bot_symbol, int(payload.leverage))
                leverage_applied_live = True
                logger.info(f"Set live leverage for bot {bot_id} ({bot_symbol}) to {payload.leverage}x")
            except Exception as e:
                leverage_applied_live = False
                leverage_error = str(e)
                logger.warning(f"Failed to set live leverage for bot {bot_id} ({bot_symbol}) to {payload.leverage}x: {e}")

    return {
        "status": "success",
        "leverage_applied_live": leverage_applied_live,
        "leverage_error": leverage_error,
    }

@app.get("/api/settings/signal-confidence")
async def get_signal_confidence(
    session: AsyncSession = Depends(get_db_session),
    cfg:     Settings     = Depends(get_current_settings),
):
    result = await session.execute(
        text("SELECT value FROM system_settings WHERE key = 'min_signal_confidence'")
    )
    row = result.fetchone()
    return {"value": float(row[0]) if row is not None else cfg.MIN_SIGNAL_CONFIDENCE}

@app.post("/api/settings/signal-confidence", dependencies=[Depends(verify_api_key)])
async def set_signal_confidence(
    payload: SignalConfidencePayload,
    session: AsyncSession = Depends(get_db_session),
):
    # trading_engine.py polls this table every 5s (same bridge pattern as
    # the kill switch) so the change takes effect live, no restart needed.
    await session.execute(text("""
        INSERT INTO system_settings (key, value)
        VALUES ('min_signal_confidence', :val)
        ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value
    """), {"val": payload.value})
    await session.commit()
    logger.info(f"Min signal confidence threshold set to {payload.value:.0%}")
    return {"status": "success", "value": payload.value}

@app.get("/api/settings/allow-short-positions")
async def get_allow_short_positions(
    session: AsyncSession = Depends(get_db_session),
    cfg:     Settings     = Depends(get_current_settings),
):
    result = await session.execute(
        text("SELECT value FROM system_flags WHERE key = 'allow_short_positions'")
    )
    row = result.fetchone()
    return {"enabled": bool(row[0]) if row is not None else cfg.ALLOW_SHORT_POSITIONS}

@app.post("/api/settings/allow-short-positions", dependencies=[Depends(verify_api_key)])
async def set_allow_short_positions(
    payload: AllowShortPositionsPayload,
    session: AsyncSession = Depends(get_db_session),
):
    # trading_engine.py polls this table every 5s (same bridge pattern as
    # the kill switch) so the change takes effect live, no restart needed.
    await session.execute(text("""
        INSERT INTO system_flags (key, value) VALUES ('allow_short_positions', :val)
        ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value
    """), {"val": payload.enabled})
    await session.commit()
    logger.info(f"Global short positions {'ENABLED' if payload.enabled else 'disabled (long-only)'} via dashboard.")
    return {"status": "success", "enabled": payload.enabled}

async def _write_settings(session: AsyncSession, flags: dict, values: dict) -> None:
    for key, val in flags.items():
        await session.execute(text("""
            INSERT INTO system_flags (key, value) VALUES (:key, :val)
            ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value
        """), {"key": key, "val": val})
    for key, val in values.items():
        await session.execute(text("""
            INSERT INTO system_settings (key, value) VALUES (:key, :val)
            ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value
        """), {"key": key, "val": val})
    await session.commit()


async def _read_settings(session: AsyncSession, flag_keys, value_keys):
    async def read(table, keys, cast):
        if not keys:
            return {}
        rows = (await session.execute(
            text(f"SELECT key, value FROM {table} WHERE key IN :keys").bindparams(bindparam("keys", expanding=True)),
            {"keys": list(keys)})).fetchall()
        return {r[0]: cast(r[1]) for r in rows}
    return await read("system_flags", flag_keys, bool), await read("system_settings", value_keys, float)


@app.get("/api/settings/order-execution")
async def get_order_execution(session: AsyncSession = Depends(get_db_session)):
    """Limit entries / limit take-profits (OrderManager; off by default) and
    how limit entries fared over the last 24 h."""
    flags, values = await _read_settings(session, ("limit_entries_enabled", "limit_take_profit_enabled"),
                                         ("limit_entry_timeout_minutes",))
    stats = (await session.execute(text("""
        SELECT COUNT(*) AS placed,
               COUNT(*) FILTER (WHERE CAST(status AS TEXT) = 'FILLED' OR COALESCE(filled_quantity, 0) > 0) AS filled,
               COUNT(*) FILTER (WHERE CAST(status AS TEXT) IN ('CANCELED', 'EXPIRED') AND COALESCE(filled_quantity, 0) = 0) AS cancelled
        FROM order_executions
        WHERE leg = 'ENTRY' AND CAST(order_type AS TEXT) = 'LIMIT' AND created_at >= :since
    """), {"since": utcnow() - timedelta(hours=24)})).mappings().one()
    return {
        "limit_entries_enabled": flags.get("limit_entries_enabled", False),
        "limit_entry_timeout_minutes": values.get("limit_entry_timeout_minutes", 5.0),
        "limit_take_profit_enabled": flags.get("limit_take_profit_enabled", False),
        "last_24h": dict(stats),
    }


@app.post("/api/settings/order-execution", dependencies=[Depends(verify_api_key)])
async def set_order_execution(payload: OrderExecutionPayload, session: AsyncSession = Depends(get_db_session)):
    # trading_engine.py polls these every 5 s (_poll_order_execution).
    flags = {k: v for k, v in {"limit_entries_enabled": payload.limit_entries_enabled,
                               "limit_take_profit_enabled": payload.limit_take_profit_enabled}.items() if v is not None}
    values = {"limit_entry_timeout_minutes": payload.limit_entry_timeout_minutes} \
        if payload.limit_entry_timeout_minutes is not None else {}
    await _write_settings(session, flags, values)
    logger.info(f"Order execution settings changed via dashboard: {flags} {values}")
    return await get_order_execution(session)


@app.get("/api/settings/exposure-cap")
async def get_exposure_cap(session: AsyncSession = Depends(get_db_session)):
    """The BTC-weighted exposure cap's setting, and its live state as the
    engine last published it (engine_health.exposure)."""
    flags, values = await _read_settings(session, ("btc_exposure_cap_enabled",), ("btc_exposure_cap_pct",))
    row = (await session.execute(text("SELECT exposure, updated_at FROM engine_health WHERE id = 1"))).fetchone()
    live = (row[0] or {}) if row else {}
    return {
        "enabled": flags.get("btc_exposure_cap_enabled", False),
        "cap_pct": values.get("btc_exposure_cap_pct", 25.0),
        "exposure_pct": live.get("exposure_pct"),
        "betas_updated_at": live.get("betas_updated_at"),
        "coins": live.get("coins"),
        "median_beta": live.get("median_beta"),
        "last_error": live.get("last_error"),
        "engine_updated_at": row[1].isoformat() + "Z" if row and row[1] else None,
    }


@app.post("/api/settings/exposure-cap", dependencies=[Depends(verify_api_key)])
async def set_exposure_cap(payload: ExposureCapPayload, session: AsyncSession = Depends(get_db_session)):
    flags = {"btc_exposure_cap_enabled": payload.enabled} if payload.enabled is not None else {}
    values = {"btc_exposure_cap_pct": payload.cap_pct} if payload.cap_pct is not None else {}
    await _write_settings(session, flags, values)
    logger.info(f"BTC-weighted exposure cap changed via dashboard: {flags} {values}")
    return await get_exposure_cap(session)


_LIVE_TEST_DEFAULT_RUN = 19
_LIVE_TEST_BEFORE_DAYS = 7


async def _live_test_settings_now(session: AsyncSession) -> dict:
    flags, values = await _read_settings(
        session, ("limit_entries_enabled", "limit_take_profit_enabled", "btc_exposure_cap_enabled"),
        ("btc_exposure_cap_pct", "min_signal_confidence"))
    return {
        "limit_entries": flags.get("limit_entries_enabled", False),
        "limit_take_profits": flags.get("limit_take_profit_enabled", False),
        "cap_pct": values.get("btc_exposure_cap_pct", 25.0) if flags.get("btc_exposure_cap_enabled", False) else None,
        "min_confidence": values.get("min_signal_confidence"),
    }


async def _live_test_period(session: AsyncSession, start: datetime, end: datetime) -> dict:
    """analytics/live_test.period_stats for trades opened in [start, end)."""
    rows = (await session.execute(text(f"""
        SELECT p.side::text AS side, p.status::text AS status, {TRADE_SIZE} AS size, p.avg_entry_price AS entry,
               p.realized_pnl, p.commission_paid AS entry_fee, DATE(p.opened_at) AS opened_day, lp.price AS mark,
               (SELECT COALESCE(SUM(o.commission_paid), 0) FROM order_executions o
                WHERE o.position_id = p.id AND o.client_order_id LIKE 'NXS_EXIT_%') AS exit_fees,
               e.price AS signal_price, e.avg_fill_price AS entry_fill,
               tp.price AS tp_target, tp.avg_fill_price AS tp_fill
        FROM positions p
        LEFT JOIN live_prices lp ON lp.symbol = p.symbol
        LEFT JOIN LATERAL (SELECT price, avg_fill_price FROM order_executions o
                           WHERE o.position_id = p.id AND o.leg = 'ENTRY' ORDER BY o.id LIMIT 1) e ON TRUE
        LEFT JOIN LATERAL (SELECT price, avg_fill_price FROM order_executions o
                           WHERE o.position_id = p.id AND o.leg = 'TP' AND CAST(o.status AS TEXT) = 'FILLED'
                           ORDER BY o.id DESC LIMIT 1) tp ON TRUE
        {ENTRY_QTY_JOIN}
        WHERE p.opened_at >= :start AND p.opened_at < :end
    """), {"start": start, "end": end})).mappings().fetchall()

    trades = []
    for r in rows:
        long = r["side"] == "LONG"
        closed = r["status"] == "CLOSED"
        unrealized = None
        if not closed and r["mark"] is not None:
            unrealized = (float(r["mark"]) - float(r["entry"] or 0)) * float(r["size"] or 0) * (1 if long else -1)
        trades.append({
            "closed": closed, "size": float(r["size"] or 0), "entry": float(r["entry"] or 0),
            "realized_pnl": float(r["realized_pnl"] or 0), "entry_fee": float(r["entry_fee"] or 0),
            "exit_fees": float(r["exit_fees"] or 0), "unrealized": unrealized, "opened_day": r["opened_day"],
            "tp_filled": r["tp_fill"] is not None,
            "entry_slippage_pct": slippage_pct("BUY" if long else "SELL", r["signal_price"], r["entry_fill"]),
            "tp_slippage_pct": slippage_pct("SELL" if long else "BUY", r["tp_target"], r["tp_fill"]),
        })
    close_all_days = (await session.execute(text("""
        SELECT COUNT(DISTINCT DATE(created_at)) FROM emergency_events
        WHERE action = 'close_all' AND status <> 'failed' AND created_at >= :start AND created_at < :end
    """), {"start": start, "end": end})).scalar() or 0
    funding = (await session.execute(text(
        "SELECT COALESCE(SUM(income), 0) FROM funding_fee_events WHERE income_time >= :start AND income_time < :end"
    ), {"start": start, "end": end})).scalar() or 0.0
    return live_test.period_stats(trades, close_all_days=int(close_all_days), funding=float(funding))


async def _live_test_backtest(session: AsyncSession, run_id: int) -> Optional[dict]:
    run = (await session.execute(text(
        "SELECT id, name, status, metrics FROM backtest_runs WHERE id = :id"), {"id": run_id})).mappings().first()
    if run is None or run["status"] != "completed":
        return None
    trades = (await session.execute(text("""
        SELECT qty, entry_price, net_pnl, entry_fee, exit_fee, exit_reason, DATE(entry_time) AS entry_day
        FROM backtest_trades WHERE run_id = :id
    """), {"id": run_id})).mappings().fetchall()
    metrics = run["metrics"] or {}
    stats = live_test.backtest_stats([dict(t) for t in trades], len(metrics.get("daily_limit_days") or []),
                                     (metrics.get("period") or {}).get("days") or 0)
    return {"id": run["id"], "name": run["name"], **stats}


@app.get("/api/live-test")
async def get_live_test(session: AsyncSession = Depends(get_db_session)):
    """
    The live test card: trades opened since the test started against the
    week before it and against the backtest it should reproduce (see
    analytics/live_test.py). Before a test is started, `before` covers the
    last week so the card shows the baseline.
    """
    _, values = await _read_settings(session, (), (
        "live_test_started_at", "live_test_backtest_run", "live_test_limit_entries", "live_test_limit_tp",
        "live_test_cap_pct", "live_test_confidence"))
    now = utcnow()
    started = values.get("live_test_started_at")
    start = utcfromtimestamp(started) if started else None
    run_id = int(values.get("live_test_backtest_run") or _LIVE_TEST_DEFAULT_RUN)
    before_end = start or now
    before = await _live_test_period(session, before_end - timedelta(days=_LIVE_TEST_BEFORE_DAYS), before_end)
    test = await _live_test_period(session, start, now) if start else None
    backtest = await _live_test_backtest(session, run_id)
    settings_now = await _live_test_settings_now(session)
    at_start = None
    if start:
        cap = values.get("live_test_cap_pct")
        at_start = {
            "limit_entries": bool(values.get("live_test_limit_entries")),
            "limit_take_profits": bool(values.get("live_test_limit_tp")),
            "cap_pct": None if cap is None or cap < 0 else cap,
            "min_confidence": None if (values.get("live_test_confidence") or -1) < 0 else values.get("live_test_confidence"),
        }
    limit_orders = None
    if start:
        limit_orders = dict((await session.execute(text("""
            SELECT COUNT(*) AS placed,
                   COUNT(*) FILTER (WHERE CAST(status AS TEXT) = 'FILLED' OR COALESCE(filled_quantity, 0) > 0) AS filled,
                   COUNT(*) FILTER (WHERE CAST(status AS TEXT) IN ('CANCELED', 'EXPIRED') AND COALESCE(filled_quantity, 0) = 0) AS cancelled
            FROM order_executions
            WHERE leg = 'ENTRY' AND CAST(order_type AS TEXT) = 'LIMIT' AND created_at >= :start
        """), {"start": start})).mappings().one())
    return {
        "started_at": start.isoformat() + "Z" if start else None,
        "target_trades": live_test.TARGET_TRADES,
        "settings_at_start": at_start,
        "settings_now": settings_now,
        "settings_changed": at_start is not None and at_start != settings_now,
        "before_days": _LIVE_TEST_BEFORE_DAYS,
        "before": before,
        "test": test,
        "limit_orders": limit_orders,
        "backtest": backtest,
        "verdict": live_test.verdict(test, backtest and backtest["per_trade_pct"]) if test else None,
    }


@app.post("/api/live-test/start", dependencies=[Depends(verify_api_key)])
async def start_live_test(payload: LiveTestStartPayload, session: AsyncSession = Depends(get_db_session)):
    """Starts (or restarts) the live test now, recording the settings in force."""
    now_settings = await _live_test_settings_now(session)
    _, values = await _read_settings(session, (), ("live_test_backtest_run",))
    run_id = payload.backtest_run_id or int(values.get("live_test_backtest_run") or _LIVE_TEST_DEFAULT_RUN)
    if await _live_test_backtest(session, run_id) is None:
        raise HTTPException(status_code=422, detail=f"Backtest #{run_id} doesn't exist or hasn't finished.")
    await _write_settings(session, {}, {
        "live_test_started_at": time.time(),
        "live_test_backtest_run": run_id,
        "live_test_limit_entries": 1.0 if now_settings["limit_entries"] else 0.0,
        "live_test_limit_tp": 1.0 if now_settings["limit_take_profits"] else 0.0,
        "live_test_cap_pct": now_settings["cap_pct"] if now_settings["cap_pct"] is not None else -1.0,
        "live_test_confidence": now_settings["min_confidence"] if now_settings["min_confidence"] is not None else -1.0,
    })
    logger.info(f"Live test started against backtest #{run_id} with settings {now_settings}.")
    return await get_live_test(session)


@app.get("/api/settings/risk-limits")
async def get_risk_limits(
    session: AsyncSession = Depends(get_db_session),
    cfg:     Settings     = Depends(get_current_settings),
):
    result = await session.execute(
        text("SELECT key, value FROM system_settings WHERE key IN ('max_concurrent_positions', 'max_aggregate_notional_pct', 'max_daily_drawdown_pct')")
    )
    rows = {r[0]: r[1] for r in result.fetchall()}
    return {
        "max_concurrent_positions": int(rows["max_concurrent_positions"]) if "max_concurrent_positions" in rows else cfg.MAX_CONCURRENT_POSITIONS,
        "max_aggregate_notional_pct": float(rows["max_aggregate_notional_pct"]) if "max_aggregate_notional_pct" in rows else cfg.MAX_AGGREGATE_NOTIONAL_PCT,
        "max_daily_drawdown_pct": float(rows["max_daily_drawdown_pct"]) if "max_daily_drawdown_pct" in rows else cfg.MAX_DAILY_DRAWDOWN_PCT,
    }

@app.post("/api/settings/risk-limits", dependencies=[Depends(verify_api_key)])
async def set_risk_limits(
    payload: RiskLimitsPayload,
    session: AsyncSession = Depends(get_db_session),
):
    # trading_engine.py polls this table every 5s (same bridge pattern as
    # the kill switch / min-signal-confidence) so both values take effect
    # live on the running RiskEngine instance, no restart needed. The
    # drawdown threshold is picked up even faster -- monitor_loop.py's
    # _check_global_drawdown reads it fresh on every one of its own
    # MONITOR_LOOP_INTERVAL_SECONDS ticks.
    await session.execute(text("""
        INSERT INTO system_settings (key, value) VALUES ('max_concurrent_positions', :mcp)
        ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value
    """), {"mcp": payload.max_concurrent_positions})
    await session.execute(text("""
        INSERT INTO system_settings (key, value) VALUES ('max_aggregate_notional_pct', :man)
        ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value
    """), {"man": payload.max_aggregate_notional_pct})
    await session.execute(text("""
        INSERT INTO system_settings (key, value) VALUES ('max_daily_drawdown_pct', :mdd)
        ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value
    """), {"mdd": payload.max_daily_drawdown_pct})
    await session.commit()
    logger.info(
        f"Risk limits updated: max_concurrent_positions={payload.max_concurrent_positions}, "
        f"max_aggregate_notional_pct={payload.max_aggregate_notional_pct:.2%}, "
        f"max_daily_drawdown_pct={payload.max_daily_drawdown_pct:.0%}"
    )
    return {
        "status": "success",
        "max_concurrent_positions": payload.max_concurrent_positions,
        "max_aggregate_notional_pct": payload.max_aggregate_notional_pct,
        "max_daily_drawdown_pct": payload.max_daily_drawdown_pct,
    }

def _epoch_iso(epoch: Optional[float]) -> Optional[str]:
    return utcfromtimestamp(float(epoch)).isoformat() + "Z" if epoch else None


async def _current_risk_equity(session: AsyncSession) -> float:
    cfg = get_current_settings()
    return await TradingRepository(session).get_risk_equity(
        _rest_client if cfg.TRADING_MODE == "live" else None, cfg.INITIAL_PAPER_BALANCE, use_live_prices=True,
    )


def _peak_drawdown_view(state: dict, equity: Optional[float]) -> dict:
    peak = state["peak"]
    return {
        "limit_pct": state["limit"],
        "limit_default_pct": settings.MAX_DRAWDOWN_FROM_PEAK_PCT,
        "limit_min_pct": peak_drawdown.LIMIT_MIN,
        "limit_max_pct": peak_drawdown.LIMIT_MAX,
        "limit_set_on_dashboard": state["limit_saved"] is not None and state["limit"] == state["limit_saved"],
        "peak": peak,
        "peak_at": _epoch_iso(state["peak_at"]),
        "equity": equity,
        "drawdown_pct": peak_drawdown.drawdown_from_peak(peak, equity) if equity is not None and peak else None,
        "breached": state["breached"],
        "breached_at": _epoch_iso(state["breached_at"]),
    }


@app.get("/api/risk/drawdown-from-peak")
async def get_peak_drawdown(session: AsyncSession = Depends(get_db_session)):
    """The Risk tab's drawdown-from-peak card (risk/peak_drawdown.py): the
    limit, the equity peak, how far below it equity is, and whether entries
    are blocked. equity is None when it can't be read right now."""
    state = await peak_drawdown.read_state(session)
    try:
        equity = await _current_risk_equity(session)
    except Exception as e:
        logger.warning(f"Drawdown-from-peak: couldn't read equity: {e}")
        equity = None
    return _peak_drawdown_view(state, equity)


class PeakDrawdownLimitPayload(BaseModel):
    limit_pct: float = Field(ge=peak_drawdown.LIMIT_MIN, le=peak_drawdown.LIMIT_MAX)


@app.post("/api/risk/drawdown-from-peak/limit")
async def set_peak_drawdown_limit(
    payload: PeakDrawdownLimitPayload,
    session: AsyncSession = Depends(get_db_session),
    _local:  None        = Depends(verify_local_access),
    _key:    None        = Depends(verify_api_key),
):
    """Sets how far equity may fall below its peak before entries are
    blocked (a fraction, within .env's own allowed range). The monitor and
    the engine use it from their next check. Raising it doesn't lift a block
    that's already on -- Reset does that."""
    before = (await peak_drawdown.read_state(session))["limit"]
    await peak_drawdown.set_limit(session, round(payload.limit_pct, 4))
    logger.warning(f"Drawdown-from-peak limit changed on the dashboard: {before:.0%} -> {payload.limit_pct:.0%}.")
    state = await peak_drawdown.read_state(session)
    try:
        equity = await _current_risk_equity(session)
    except Exception as e:
        logger.warning(f"Drawdown-from-peak: couldn't read equity: {e}")
        equity = None
    return _peak_drawdown_view(state, equity)


@app.post("/api/risk/drawdown-from-peak/reset")
async def reset_peak_drawdown(
    session: AsyncSession = Depends(get_db_session),
    _local:  None        = Depends(verify_local_access),
    _key:    None        = Depends(verify_api_key),
):
    """Lifts the drawdown-from-peak block and starts the peak over from the
    current equity -- the deliberate step the limit waits for."""
    try:
        equity = await _current_risk_equity(session)
    except Exception as e:
        logger.error(f"Drawdown-from-peak reset: couldn't read equity: {e}")
        raise HTTPException(status_code=503, detail="Couldn't read your account equity from Binance. Nothing changed; try again.")
    await peak_drawdown.reset(session, equity)
    logger.warning(f"Drawdown-from-peak limit reset via dashboard: peak starts over at ${equity:,.2f}.")
    return _peak_drawdown_view(await peak_drawdown.read_state(session), equity)


@app.get("/api/settings/dynamic-sizing")
async def get_dynamic_sizing(
    session: AsyncSession = Depends(get_db_session),
    cfg:     Settings     = Depends(get_current_settings),
):
    """
    Alternative to manually setting each bot's Investment Amount: when
    enabled, trading_engine.py overrides every strategy's effective
    investment_amount at runtime, derived from the SAME aggregate budget
    Max Margin Utilization / Max Concurrent Trades already enforce --
    (max_aggregate_notional_pct * equity) / max_concurrent_positions is
    the margin each of that many concurrent slots gets, scaled by that
    bot's own leverage into its actual position size. Never writes back
    to bot_configs.investment_amount, so turning this off instantly
    reverts every bot to whatever was manually set, unchanged.

    Returned regardless of enabled state, so the Risk tab can preview
    "this is what each bot would get" before switching it on.
    """
    flag_row = await session.execute(text("SELECT value FROM system_flags WHERE key = 'dynamic_sizing_enabled'"))
    enabled = bool(flag_row.scalar() or False)

    limits_row = await session.execute(
        text("SELECT key, value FROM system_settings WHERE key IN ('max_concurrent_positions', 'max_aggregate_notional_pct')")
    )
    limits = {r[0]: r[1] for r in limits_row.fetchall()}
    max_concurrent = int(limits.get("max_concurrent_positions", cfg.MAX_CONCURRENT_POSITIONS))
    max_agg_pct = float(limits.get("max_aggregate_notional_pct", cfg.MAX_AGGREGATE_NOTIONAL_PCT))

    repo = TradingRepository(session)
    current_equity = await repo.get_current_equity(cfg.INITIAL_PAPER_BALANCE)
    equity_baseline = await repo.get_or_create_daily_baseline(current_equity)

    margin_per_slot = (max_agg_pct * equity_baseline) / max(1, max_concurrent)

    return {
        "enabled": enabled,
        "equity_baseline": round(equity_baseline, 2),
        "max_concurrent_positions": max_concurrent,
        "max_aggregate_notional_pct": max_agg_pct,
        "margin_per_slot": round(margin_per_slot, 2),
    }

@app.post("/api/settings/dynamic-sizing", dependencies=[Depends(verify_api_key)])
async def set_dynamic_sizing(
    payload: DynamicSizingPayload,
    session: AsyncSession = Depends(get_db_session),
):
    # trading_engine.py polls this every 5s (same bridge pattern as
    # allow_short_positions/kill_switch) so the change takes effect live.
    await session.execute(text("""
        INSERT INTO system_flags (key, value) VALUES ('dynamic_sizing_enabled', :val)
        ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value
    """), {"val": payload.enabled})
    await session.commit()
    logger.info(f"Dynamic position sizing {'ENABLED' if payload.enabled else 'disabled'} via dashboard.")
    return {"status": "success", "enabled": payload.enabled}

async def _reserved_margin_status(session: AsyncSession, cfg: Settings) -> dict:
    """The Risk tab's Reserved Margin card: the portions, what's in use now,
    and whether more trades are open than the current limit allows."""
    reserves = await reserved_margin.read(session)
    limits = dict((await session.execute(text(
        "SELECT key, value FROM system_settings WHERE key IN ('max_concurrent_positions', 'max_aggregate_notional_pct')"
    ))).fetchall())
    max_concurrent = int(limits.get("max_concurrent_positions", cfg.MAX_CONCURRENT_POSITIONS))
    max_margin_pct = float(limits.get("max_aggregate_notional_pct", cfg.MAX_AGGREGATE_NOTIONAL_PCT))
    repo = TradingRepository(session)
    equity_baseline = await repo.get_or_create_daily_baseline(await repo.get_current_equity(cfg.INITIAL_PAPER_BALANCE))
    # What the engine counts against the limit: open positions plus entries
    # still waiting for their first fill.
    in_use = (await session.execute(text("""
        SELECT (SELECT COUNT(*) FROM positions WHERE status = 'OPEN')
             + (SELECT COUNT(*) FROM order_executions
                WHERE leg = 'ENTRY' AND position_id IS NULL AND status IN ('PENDING_NEW', 'NEW', 'PARTIALLY_FILLED'))
    """))).scalar() or 0
    cap = reserved_margin.trade_cap(max_concurrent, reserves.active_share)
    portions = reserves.portions(max_concurrent, max_margin_pct)
    for p in portions:
        p["margin_usd"] = round(p["margin_pct"] * equity_baseline, 2)
    active_margin_pct = max_margin_pct * reserves.active_share
    return {
        "max_concurrent_positions": max_concurrent,
        "max_aggregate_notional_pct": max_margin_pct,
        "equity_baseline": round(equity_baseline, 2),
        "portions": portions,
        "active_share": reserves.active_share,
        "trade_cap": cap,
        "margin_pct": active_margin_pct,
        "margin_usd": round(active_margin_pct * equity_baseline, 2),
        "in_use": int(in_use),
        # More trades open (or pending) than the limit: no new entries until
        # positions close at their own targets and the count is below it.
        "reducing": int(in_use) > cap,
        "entries_paused": int(in_use) >= cap,
        "limits": {"reserve_share_max": reserved_margin.RESERVE_SHARE_MAX,
                   "default_share_min": reserved_margin.DEFAULT_PORTION_MIN},
    }


@app.get("/api/settings/reserved-margin")
async def get_reserved_margin(
    session: AsyncSession = Depends(get_db_session),
    cfg:     Settings     = Depends(get_current_settings),
):
    return await _reserved_margin_status(session, cfg)


@app.post("/api/settings/reserved-margin", dependencies=[Depends(verify_api_key)])
async def set_reserved_margin(
    payload: ReservedMarginPayload,
    session: AsyncSession = Depends(get_db_session),
    cfg:     Settings     = Depends(get_current_settings),
):
    """Saves the reserve switches and/or split; the engine picks it up with
    the Risk tab limits (within ~5 s). Never closes anything: with fewer
    slots than open trades, entries just stay paused until positions close."""
    current = await reserved_margin.read(session)
    new_shares = {n: v for n in reserved_margin.RESERVES if (v := getattr(payload, f"reserve_{n}_share")) is not None}
    switches = {n: v for n in reserved_margin.RESERVES if (v := getattr(payload, f"reserve_{n}_enabled")) is not None}
    shares = [new_shares.get(n, share) for n, share in zip(reserved_margin.RESERVES, current.shares)]
    if new_shares:
        problem = reserved_margin.shares_problem(shares)
        if problem:
            raise HTTPException(status_code=400, detail=problem)
    # A changed split is saved whole: a reserve without its own row would
    # otherwise resize itself when another one changes.
    await reserved_margin.save(session, shares=shares if new_shares else None, enabled=switches)
    await session.commit()
    status = await _reserved_margin_status(session, cfg)
    reserves_now = ", ".join(f"reserve {n} {'on' if p['enabled'] else 'off'} ({p['share']:.0%})"
                             for n, p in zip(reserved_margin.RESERVES, status["portions"][1:]))
    logger.info(f"Reserved margin updated via dashboard: {reserves_now} -> "
                f"up to {status['trade_cap']} trades, {status['in_use']} in use")
    return status


@app.get("/api/portfolio/performance")
async def get_portfolio_performance(
    session: AsyncSession = Depends(get_db_session),
    cfg:     Settings     = Depends(get_current_settings),
):
    """
    Real cumulative-equity curve built from closed positions' realized
    PnL. Previously this queried `WHERE status = 'filled'` (lowercase)
    against an uppercase-stored enum, so it always matched zero rows and
    silently fell back to a fully fabricated, ever-rising synthetic
    series — the chart looked alive even with zero real trading activity.
    """
    result = await session.execute(text("""
        SELECT DATE(closed_at) as date, SUM(realized_pnl) as daily_pnl
        FROM positions
        WHERE status = 'CLOSED' AND closed_at IS NOT NULL
        GROUP BY DATE(closed_at)
        ORDER BY date ASC
    """))
    rows = result.mappings().fetchall()

    if not rows:
        # Honest fallback: a flat line at the starting balance, not a
        # fabricated rising curve implying trades that never happened.
        today = utcnow().date()
        return [{"date": today.strftime("%b %d"), "net": cfg.INITIAL_PAPER_BALANCE}]

    equity = cfg.INITIAL_PAPER_BALANCE
    chart_data = []
    for row in rows:
        equity += float(row["daily_pnl"])
        chart_data.append({"date": row["date"].strftime("%b %d"), "net": round(equity, 2)})
    return chart_data

@app.get("/api/portfolio/summary")
async def get_portfolio_summary(
    session: AsyncSession = Depends(get_db_session),
    cfg:     Settings     = Depends(get_current_settings),
):
    """
    Real numbers for the Dashboard's top banner and 4-card row — replaces
    what used to be literals hardcoded straight into the JSX (a fixed
    $284,592.45 portfolio value, a fixed 78.5% win rate, a fixed "92.3%
    AI Accuracy" that had no underlying model to measure in the first
    place). Equity and its historical curve are derived the same way as
    everywhere else in this codebase: TradingRepository.get_current_equity
    (shared with the drawdown kill switch) for "right now", and the same
    ledger valued at the start of each period (ledger_value_at, open
    positions at their price then) for "as of N days ago".
    """
    repo = TradingRepository(session)
    initial_balance = cfg.INITIAL_PAPER_BALANCE
    current_equity = await repo.get_current_equity(initial_balance)

    # current_equity above is our own locally-simulated ledger (starting
    # balance + realized PnL - commission + unrealized PnL), which the
    # historical P&L deltas below are intentionally still computed against.
    # But as the *displayed* "right now" total it drifts from the real
    # account once TRADING_MODE=live — it never sees funding fees, manual
    # transfers, or Binance's own mark price. Confirmed live: it showed
    # $10,028 while Binance's own Margin Balance was $10,796. Prefer the
    # real account total for display only; fall back to the local value
    # if Binance can't be reached.
    display_equity = current_equity
    if cfg.TRADING_MODE == "live":
        try:
            display_equity = await _rest_client.get_total_margin_balance_usd()
        except Exception as e:
            logger.warning(f"Could not fetch live account balance from Binance, falling back to local ledger equity: {e}")

    # Each "change over period X" compares against what the same ledger was
    # worth at the start of X -- realized P/L, entry fees and funding up to
    # then, plus positions open then valued at their price then. The old
    # baseline (closed-trade P/L by calendar day, with no fees or open
    # positions) was measured differently from current_equity, so e.g. the
    # "24h" figure charged yesterday's fees and yesterday's open-position
    # losses to today, and it reset at UTC midnight rather than rolling.
    now = utcnow()
    ledger = await _load_ledger_events(session)

    async def equity_asof(ts) -> float:
        return await _ledger_equity_at(session, ledger, initial_balance, ts)

    equity_yesterday = await equity_asof(now - timedelta(days=1))
    equity_7d_ago = await equity_asof(now - timedelta(days=7))
    equity_30d_ago = await equity_asof(now - timedelta(days=30))
    equity_month_start = await equity_asof(datetime(now.year, now.month, 1))

    pnl_today = current_equity - equity_yesterday
    pnl_7d = current_equity - equity_7d_ago
    pnl_30d = current_equity - equity_30d_ago
    pnl_mtd = current_equity - equity_month_start
    pnl_all_time = current_equity - initial_balance

    perf_rows = (await session.execute(text("""
        SELECT
            COUNT(*) FILTER (WHERE status = 'CLOSED') AS closed_trades,
            COUNT(*) FILTER (WHERE status = 'CLOSED' AND realized_pnl > 0) AS wins,
            COUNT(*) FILTER (WHERE status = 'CLOSED' AND realized_pnl <= 0) AS losses,
            COUNT(*) FILTER (WHERE status = 'OPEN') AS open_positions
        FROM positions
    """))).mappings().fetchone()
    closed_trades = int(perf_rows["closed_trades"] or 0)
    wins = int(perf_rows["wins"] or 0)
    losses = int(perf_rows["losses"] or 0)
    open_positions = int(perf_rows["open_positions"] or 0)
    win_rate_pct = (wins / closed_trades * 100) if closed_trades else 0.0

    # get_current_equity() doesn't expose unrealized PnL on its own, so
    # recompute it directly (same per-position math it uses internally).
    unrealized_total = 0.0
    for position in await repo.list_open_positions():
        price = await repo.get_latest_price(position.symbol)
        if price is None:
            continue
        side = position.side.value if hasattr(position.side, "value") else position.side
        entry = float(position.avg_entry_price)
        size = float(position.size)
        unrealized_total += (price - entry) * size if side == "LONG" else (entry - price) * size

    recent_signals_buy = sum(1 for s in RECENT_SIGNALS if s.get("side") == "BUY")
    recent_signals_sell = sum(1 for s in RECENT_SIGNALS if s.get("side") == "SELL")

    return {
        "total_equity":        round(display_equity, 2),
        "change_24h_abs":      round(pnl_today, 2),
        "change_24h_pct":      round((pnl_today / equity_yesterday * 100), 2) if equity_yesterday else 0.0,
        "pnl_today":           round(pnl_today, 2),
        "pnl_7d":              round(pnl_7d, 2),
        "pnl_30d":             round(pnl_30d, 2),
        "pnl_mtd":             round(pnl_mtd, 2),
        "pnl_mtd_pct":         round((pnl_mtd / equity_month_start * 100), 2) if equity_month_start else 0.0,
        "pnl_all_time":        round(pnl_all_time, 2),
        "win_rate_pct":        round(win_rate_pct, 1),
        "wins":                wins,
        "losses":              losses,
        "closed_trades":       closed_trades,
        "open_positions":      open_positions,
        "unrealized_pnl":      round(unrealized_total, 2),
        "active_signals":      len(RECENT_SIGNALS),
        "active_signals_buy":  recent_signals_buy,
        "active_signals_sell": recent_signals_sell,
    }

@app.get("/api/trades")
async def get_recent_trades(session: AsyncSession = Depends(get_db_session), bot_id: int | None = None):
    """
    Real per-trade (per-position) history — previously this queried raw
    order_executions rows and hardcoded exit price and P&L to "—" always,
    regardless of what actually happened. A "trade" here means a round
    trip (open -> close), matching what /api/bots already counts as
    "Trades" for a bot — not a raw order row (an entry alone produces an
    order, plus a stop-loss order, plus a take-profit order, most of
    which never fill; showing those as separate "trades" overcounts by
    a lot, which is exactly what the old order-level Bot Trades popup did).

    Exit price comes from whichever order actually closed the position
    (the NXS_EXIT_<position_id>_* convention used everywhere else in this
    codebase to identify a bracket/exit order, same as /api/orders' P&L
    join). A still-OPEN position has no exit order yet, so its "exit" is
    the current mark price and its P&L is unrealized rather than realized.
    """
    try:
        # The dashboard's Trade History widget wants genuinely ALL trades
        # (it paginates client-side, same pattern as the Orders tab) --
        # no LIMIT at all for the fleet-wide view. A bot-scoped request
        # (Bot Center's "View Details") still caps at 200; that popup was
        # never meant to page through a single bot's entire history.
        query = """
            SELECT p.id, p.bot_id, p.strategy_id, p.symbol, p.side, p.size, p.avg_entry_price,
                   p.realized_pnl, p.status, p.opened_at, p.closed_at,
                   exit_order.avg_fill_price as exit_price
            FROM positions p
            LEFT JOIN order_executions exit_order
                ON exit_order.position_id = p.id
               AND exit_order.status = 'FILLED'
               AND exit_order.client_order_id LIKE 'NXS_EXIT_%'
        """
        params = {}
        if bot_id is not None:
            query += " WHERE p.bot_id = :bot_id"
            params["bot_id"] = bot_id
        # Most recent first, by when the trade was OPENED -- matches the
        # widget's default sort (a still-open position sorts by opened_at
        # too, since it has no closed_at yet).
        query += " ORDER BY p.opened_at DESC"
        if bot_id is not None:
            query += " LIMIT 200"

        result = await session.execute(text(query), params)
        rows = result.mappings().fetchall()

        trades = []
        for row in rows:
            is_open = row["status"] == "OPEN"
            entry = float(row["avg_entry_price"])
            size = float(row["size"])
            is_long = row["side"] == "LONG"

            if is_open:
                mark_row = await session.execute(
                    text("SELECT close FROM candlesticks WHERE symbol = :symbol ORDER BY timestamp DESC LIMIT 1"),
                    {"symbol": row["symbol"]},
                )
                mark = mark_row.scalar()
                exit_price = float(mark) if mark is not None else entry
                pnl = (exit_price - entry) * size if is_long else (entry - exit_price) * size
                status = "Open"
            else:
                exit_price = float(row["exit_price"]) if row["exit_price"] is not None else None
                pnl = float(row["realized_pnl"]) if row["realized_pnl"] is not None else None
                status = "Profit" if (pnl or 0) >= 0 else "Loss"

            trades.append({
                "id":        row["id"],
                "botId":     row["bot_id"],
                "pair":      row["symbol"],
                "type":      row["strategy_id"],
                "side":      row["side"],
                "entry":     round(entry, 8),
                "exit":      round(exit_price, 8) if exit_price is not None else None,
                "pnl":       round(pnl, 2) if pnl is not None else None,
                "status":    status,
                "timestamp": row["opened_at"].isoformat() + "Z" if row["opened_at"] else None,
                "closedAt":  row["closed_at"].isoformat() + "Z" if row["closed_at"] else None,
            })
        return trades
    except Exception as e:
        logger.error(f"Failed to fetch trades: {e}")
        return []

_TRADE_HISTORY_RANGES = {"24H": timedelta(days=1), "7D": timedelta(days=7), "30D": timedelta(days=30)}

@app.get("/api/trade-history")
async def get_trade_history(
    session: AsyncSession = Depends(get_db_session),
    range_key: str = Query("ALL", alias="range"),
):
    """
    Fill-level history for the Trade History tab: every FILLED order in the
    range (24H, 7D, 30D, YTD or ALL) with its leg, fee and -- on exit fills --
    the gross price P/L it locked in against the position's average entry,
    plus the headline figures, volume series and per-pair breakdown from
    analytics/trade_history.py. Fill time is the order's updated_at.
    """
    now = utcnow()
    range_key, since = _history_since(range_key, now)

    rows = (await session.execute(text("""
        SELECT o.id, o.symbol, o.side, o.leg, o.client_order_id, o.strategy_id, o.bot_id,
               o.filled_quantity, o.avg_fill_price, o.commission_paid, o.commission_asset,
               o.updated_at, p.side AS position_side, p.avg_entry_price, p.status AS position_status,
               entry.fee AS entry_fee, entry.qty AS entry_qty,
               p.realized_pnl AS position_realized, ex.qty AS exits_qty, ex.fee AS exits_fee,
               ex.notional AS exits_notional
        FROM order_executions o
        LEFT JOIN positions p ON p.id = o.position_id
        LEFT JOIN LATERAL (
            SELECT SUM(x.filled_quantity) AS qty, SUM(x.commission_paid) AS fee,
                   SUM(x.filled_quantity * x.avg_fill_price) AS notional
            FROM order_executions x
            WHERE x.position_id = o.position_id AND x.filled_quantity > 0
              AND (x.leg <> 'ENTRY' OR (x.leg IS NULL AND x.client_order_id LIKE :exit_like))
        ) ex ON TRUE
        LEFT JOIN LATERAL (
            SELECT SUM(e.commission_paid) AS fee, SUM(e.filled_quantity) AS qty
            FROM order_executions e
            WHERE e.position_id = o.position_id AND e.status = 'FILLED'
              AND (e.leg = 'ENTRY' OR (e.leg IS NULL AND e.client_order_id NOT LIKE :exit_like))
        ) entry ON TRUE
        WHERE o.status = 'FILLED' AND o.filled_quantity > 0 AND o.updated_at IS NOT NULL
          AND (CAST(:since AS TIMESTAMP) IS NULL OR o.updated_at >= :since)
        ORDER BY o.updated_at DESC
    """), {"since": since, "exit_like": TradingRepository.EXIT_ORDER_ID_LIKE})).mappings().fetchall()

    def _enum(v):
        return v.value if hasattr(v, "value") else v

    fills = []
    for r in rows:
        qty, price = float(r["filled_quantity"]), float(r["avg_fill_price"] or 0.0)
        # Older rows predate the leg column; exit orders are recognisable
        # by the NXS_EXIT_<position_id>_* client id convention.
        leg = r["leg"] or ("EXIT" if (r["client_order_id"] or "").startswith("NXS_EXIT_") else "ENTRY")
        is_exit = leg != "ENTRY"
        pnl = None
        entry_fee_share = None
        if is_exit and r["avg_entry_price"] is not None and r["position_side"] is not None:
            pnl = fill_realized_pnl(_enum(r["position_side"]), float(r["avg_entry_price"]), price, qty)
            # An exit that filled in several trades stores one average
            # price rounded to the tick, which drifts from the P/L the OMS
            # booked per trade (confirmed live: a 15,090 GRT take-profit
            # was 1.4 cents off). Spread the position's booked-vs-recomputed
            # gap over its exits by quantity so the totals match exactly.
            if r["position_realized"] is not None and r["exits_qty"]:
                exits_qty = float(r["exits_qty"])
                booked_gross = float(r["position_realized"]) + float(r["exits_fee"] or 0.0)
                recomputed = fill_realized_pnl(
                    _enum(r["position_side"]), float(r["avg_entry_price"]),
                    float(r["exits_notional"] or 0.0) / exits_qty, exits_qty,
                )
                pnl += (booked_gross - recomputed) * qty / exits_qty
            # This exit's slice of the opening fee, so Realised P&L is net
            # of both legs' fees like the Dashboard's P&L Composition.
            if r["entry_fee"] and r["entry_qty"]:
                entry_fee_share = float(r["entry_fee"]) * min(1.0, qty / float(r["entry_qty"]))
        fills.append({
            "id": r["id"], "symbol": r["symbol"], "side": _enum(r["side"]),
            "leg": leg, "role": "Exit" if is_exit else "Entry",
            "strategy": r["strategy_id"], "bot_id": r["bot_id"],
            "price": price, "quantity": qty, "total": qty * price,
            "fee": float(r["commission_paid"] or 0.0), "fee_asset": r["commission_asset"],
            "realized_pnl": pnl,
            "entry_fee_share": entry_fee_share,
            "has_position": r["position_status"] is not None,
            "position_open": _enum(r["position_status"]) == "OPEN",
            "time": r["updated_at"],
        })

    summary = summarize_fills(fills, now)
    for f in fills:
        f["time"] = f["time"].isoformat() + "Z"
    return {"range": range_key, "summary": summary, "fills": fills}

def _history_since(range_key: str, now):
    """Window start for the history tabs' range picker (24H/7D/30D/YTD/ALL)."""
    range_key = range_key.upper()
    if range_key in _TRADE_HISTORY_RANGES:
        return range_key, now - _TRADE_HISTORY_RANGES[range_key]
    if range_key == "YTD":
        return range_key, datetime(now.year, 1, 1)
    return "ALL", None

@app.get("/api/order-history")
async def get_order_history(
    session: AsyncSession = Depends(get_db_session),
    range_key: str = Query("ALL", alias="range"),
):
    """
    Every finished order (filled, partially filled, cancelled, rejected,
    expired) completed in the range, with execution quality: slippage
    against the price the order expected (the signal price for a market
    order, the trigger for a take-profit / stop) and time from placement to
    fill. Completion time is the order's updated_at.

    Also every order still OPEN (NEW / PENDING_NEW -- e.g. a resting
    take-profit), whatever its age, since this tab replaced the Orders
    tab. They're listed with status_group "open" but kept out of the
    summary: fill rate, slippage and timing describe resolved orders only.
    """
    now = utcnow()
    range_key, since = _history_since(range_key, now)
    rows = (await session.execute(text("""
        SELECT id, client_order_id, symbol, side, order_type, status, leg, price, quantity,
               filled_quantity, avg_fill_price, commission_paid, strategy_id,
               rejection_reason, review_reason, created_at, updated_at
        FROM order_executions
        WHERE CAST(status AS TEXT) IN :statuses AND updated_at IS NOT NULL
          AND (CAST(:since AS TIMESTAMP) IS NULL OR updated_at >= :since)
        ORDER BY updated_at DESC
    """).bindparams(bindparam("statuses", expanding=True)),
        {"statuses": list(STATUS_GROUPS), "since": since})).mappings().fetchall()
    open_rows = (await session.execute(text("""
        SELECT id, client_order_id, symbol, side, order_type, status, leg, price, quantity,
               filled_quantity, avg_fill_price, commission_paid, strategy_id,
               rejection_reason, review_reason, created_at, updated_at
        FROM order_executions
        WHERE CAST(status AS TEXT) IN ('NEW', 'PENDING_NEW')
        ORDER BY created_at DESC
    """))).mappings().fetchall()

    def _enum(v):
        return v.value if hasattr(v, "value") else v

    orders = []
    for r in list(open_rows) + list(rows):
        status, side = _enum(r["status"]), _enum(r["side"])
        expected = float(r["price"] or 0.0)
        qty, filled_qty = float(r["quantity"] or 0.0), float(r["filled_quantity"] or 0.0)
        fill_price = float(r["avg_fill_price"]) if r["avg_fill_price"] else None
        traded = filled_qty > 0 and fill_price is not None
        slip = slippage_pct(side, expected, fill_price) if traded else None
        fill_seconds = (r["updated_at"] - r["created_at"]).total_seconds() if traded and r["created_at"] else None
        orders.append({
            "id": r["id"], "client_order_id": r["client_order_id"], "symbol": r["symbol"],
            "side": side, "type": _enum(r["order_type"]), "status": status, "leg": r["leg"],
            "strategy": r["strategy_id"],
            "price": expected or None, "fill_price": fill_price,
            "quantity": filled_qty if traded else qty,
            "filled_pct": filled_qty / qty * 100.0 if qty else None,
            "total": (filled_qty * fill_price) if traded else qty * expected,
            "ordered_total": qty * expected,
            "fee": float(r["commission_paid"] or 0.0),
            "slippage_pct": slip,
            "cost": slip / 100.0 * filled_qty * expected if slip is not None else None,
            "fill_seconds": fill_seconds,
            "reason": r["rejection_reason"] or r["review_reason"] or None,
            "created": r["created_at"], "completed": r["updated_at"] if status in STATUS_GROUPS else None,
        })

    finished = [o for o in orders if o["status"] in STATUS_GROUPS]
    summary = summarize_orders(finished, now)
    summary["counts"]["open"] = len(orders) - len(finished)
    summary["counts"]["all"] = len(orders)
    for o in orders:
        o["created"] = o["created"].isoformat() + "Z" if o["created"] else None
        o["completed"] = o["completed"].isoformat() + "Z" if o["completed"] else None
    return {"range": range_key, "summary": summary, "orders": orders}

@app.get("/api/analytics")
async def get_trade_analytics(
    session: AsyncSession = Depends(get_db_session),
    days: int | None = None,
):
    """
    Behavioural analytics for the Analytics tab -- win rate, profit factor,
    return distribution, fill-time heatmap, per-pair performance, and hold
    time vs return. `days` limits it to trades closed (and fills made) in
    the last N days; omitted means since inception.

    P/L here is NET of fees (realized_pnl - commission_paid), so it can
    differ slightly from Trade History's gross per-trade P/L. Returns are
    on margin (notional / leverage), matching how Goal Hunter sizes its
    targets. The computation itself lives in analytics/trade_analytics.py.
    """
    cutoff = utcnow() - timedelta(days=days) if days else None
    params = {"cutoff": cutoff}

    # A deleted bot's bot_configs row is gone with it -- fall back to 5x,
    # the same default every bot is created with, rather than 1x (which
    # would understate every return on margin by the leverage factor).
    closed_rows = (await session.execute(text(f"""
        SELECT p.symbol, {TRADE_SIZE} AS size, p.avg_entry_price, p.realized_pnl, p.commission_paid,
               p.opened_at, p.closed_at, COALESCE(bc.leverage, 5.0) AS leverage
        FROM positions p
        LEFT JOIN bot_configs bc ON bc.bot_id = p.bot_id
        {ENTRY_QTY_JOIN}
        WHERE p.status = 'CLOSED'
          AND (CAST(:cutoff AS TIMESTAMP) IS NULL OR p.closed_at >= :cutoff)
    """), params)).mappings().fetchall()

    fill_rows = (await session.execute(text("""
        SELECT opened_at AS ts FROM positions
         WHERE opened_at IS NOT NULL AND (CAST(:cutoff AS TIMESTAMP) IS NULL OR opened_at >= :cutoff)
        UNION ALL
        SELECT closed_at AS ts FROM positions
         WHERE closed_at IS NOT NULL AND (CAST(:cutoff AS TIMESTAMP) IS NULL OR closed_at >= :cutoff)
    """), params)).fetchall()

    open_count = (await session.execute(text("SELECT COUNT(*) FROM positions WHERE status = 'OPEN'"))).scalar()

    trades = [{
        "symbol":    r["symbol"],
        "net_pnl":   float(r["realized_pnl"] or 0.0) - float(r["commission_paid"] or 0.0),
        "size":      float(r["size"] or 0.0),
        "entry":     float(r["avg_entry_price"] or 0.0),
        "leverage":  float(r["leverage"]),
        "opened_at": r["opened_at"],
        "closed_at": r["closed_at"],
    } for r in closed_rows]
    fill_times = [r[0] for r in fill_rows]

    result = compute_trade_analytics(trades, fill_times)
    first_activity = min(fill_times) if fill_times else None
    result["meta"] = {
        "days": days,
        "since": first_activity.isoformat() + "Z" if first_activity else None,
        "open_positions": open_count,
    }
    return result

@app.get("/api/strategy-scorecard")
async def get_strategy_scorecard(
    session: AsyncSession = Depends(get_db_session),
    days: int | None = None,
):
    """
    What each strategy has really made: trades closed in the last `days`
    (omitted: since the first trade) plus every open position counted at
    the last price as if closed now, and funding. How far each trade went
    against its entry comes from the stored 1-minute candles. The numbers
    are computed in analytics/strategy_scorecard.py.
    """
    cutoff = utcnow() - timedelta(days=days) if days else None
    rows = (await session.execute(text(f"""
        WITH p AS (
            SELECT p.id, p.strategy_id, p.symbol, p.side::text AS side, {TRADE_SIZE} AS size, p.avg_entry_price,
                   p.status::text AS status, p.realized_pnl, p.commission_paid, p.opened_at, p.closed_at,
                   COALESCE(bc.leverage, 5.0) AS leverage, lp.price AS mark
            FROM positions p
            LEFT JOIN bot_configs bc ON bc.bot_id = p.bot_id
            LEFT JOIN live_prices lp ON lp.symbol = p.symbol
            {ENTRY_QTY_JOIN}
            WHERE p.status = 'OPEN'
               OR (p.status = 'CLOSED' AND (CAST(:cutoff AS TIMESTAMP) IS NULL OR p.closed_at >= :cutoff))
        )
        SELECT p.*, (
            SELECT MIN(CASE WHEN p.side = 'LONG' THEN c.low / p.avg_entry_price - 1
                            ELSE 1 - c.high / p.avg_entry_price END) * 100
            FROM candlesticks c
            WHERE c.symbol = p.symbol AND c.interval = '1m' AND p.avg_entry_price > 0
              AND c.timestamp >= p.opened_at
              AND c.timestamp <= COALESCE(p.closed_at, NOW() AT TIME ZONE 'UTC')
        ) AS adverse_pct
        FROM p
    """), {"cutoff": cutoff})).mappings().fetchall()

    funding_rows = (await session.execute(text("""
        SELECT symbol, SUM(income) FROM funding_fee_events
        WHERE income_time >= COALESCE(CAST(:cutoff AS TIMESTAMP), (SELECT MIN(opened_at) FROM positions))
        GROUP BY symbol
    """), {"cutoff": cutoff})).fetchall()

    positions = [{
        "strategy_id":     r["strategy_id"],
        "symbol":          r["symbol"],
        "side":            r["side"],
        "size":            float(r["size"] or 0.0),
        "entry":           float(r["avg_entry_price"] or 0.0),
        "leverage":        float(r["leverage"]),
        "status":          r["status"],
        "realized_pnl":    float(r["realized_pnl"] or 0.0),
        "commission_paid": float(r["commission_paid"] or 0.0),
        "opened_at":       r["opened_at"],
        "closed_at":       r["closed_at"],
        "mark":            float(r["mark"]) if r["mark"] is not None else None,
        "adverse_pct":     float(r["adverse_pct"]) if r["adverse_pct"] is not None else None,
    } for r in rows]
    result = compute_scorecard(positions, {sym: float(amount or 0.0) for sym, amount in funding_rows}, utcnow())
    first = (await session.execute(text("SELECT MIN(opened_at) FROM positions"))).scalar()
    result["meta"] = {"days": days, "since": first.isoformat() + "Z" if first else None}
    return result


# (monotonic time, result) of the last Binance comparison -- it costs ~100
# request weight, so it's reused for this long by every caller.
_BINANCE_CHECK_TTL_SECONDS = 120.0
_binance_check_cache: Optional[tuple] = None


async def _binance_income_total(income_type: str, start_ms: int) -> float:
    total, start = 0.0, start_ms
    while True:
        page = await _rest_client.get_income_history(income_type=income_type, start_time_ms=start, limit=1000)
        total += sum(float(r["income"]) for r in page)
        if len(page) < 1000:
            return total
        start = int(page[-1]["time"]) + 1


@app.get("/api/strategy-scorecard/binance-check")
async def get_strategy_scorecard_binance_check(session: AsyncSession = Depends(get_db_session)):
    """
    Does the ledger match Binance? Since the first trade: realized P&L net
    of every fee against Binance's REALIZED_PNL + COMMISSION income, and
    funding against its FUNDING_FEE income -- the wallet balance's own
    movements. Unrealized P&L is shown side by side (the ledger prices at
    the last trade, Binance at the mark price, so it isn't judged).
    """
    global _binance_check_cache
    if get_current_settings().TRADING_MODE != "live":
        return {"available": False, "reason": "Paper mode has no Binance account to compare with."}
    if _binance_check_cache and time.monotonic() - _binance_check_cache[0] < _BINANCE_CHECK_TTL_SECONDS:
        return _binance_check_cache[1]

    first = (await session.execute(text("SELECT MIN(opened_at) FROM positions"))).scalar()
    if first is None:
        return {"available": False, "reason": "No trades yet."}
    # A minute early: an entry's fill is stamped a few ms before its position row.
    start = first - timedelta(minutes=1)
    ledger_row = (await session.execute(text("""
        SELECT COALESCE(SUM(realized_pnl), 0) - COALESCE(SUM(commission_paid), 0) FROM positions WHERE opened_at >= :start
    """), {"start": start})).scalar()
    ledger_funding = (await session.execute(text(
        "SELECT COALESCE(SUM(income), 0) FROM funding_fee_events WHERE income_time >= :start"
    ), {"start": start})).scalar()
    ledger_unrealized = (await session.execute(text("""
        SELECT COALESCE(SUM((lp.price - p.avg_entry_price) * p.size * CASE WHEN p.side = 'LONG' THEN 1 ELSE -1 END), 0)
        FROM positions p JOIN live_prices lp ON lp.symbol = p.symbol WHERE p.status = 'OPEN'
    """))).scalar()

    try:
        start_ms = to_epoch_ms(start)
        realized = await _binance_income_total("REALIZED_PNL", start_ms)
        commission = await _binance_income_total("COMMISSION", start_ms)
        funding = await _binance_income_total("FUNDING_FEE", start_ms)
        unrealized = sum(float(p.get("unRealizedProfit", 0) or 0) for p in await _rest_client.get_positions())
    except Exception as e:
        logger.warning(f"Scorecard Binance check failed: {e}")
        return {"available": False, "reason": "Binance couldn't be reached; try again in a minute."}

    result = {
        "available": True,
        "since": start.isoformat() + "Z",
        "checked_at": utcnow().isoformat() + "Z",
        **compare_with_binance(
            {"wallet": float(ledger_row), "funding": float(ledger_funding), "unrealized": float(ledger_unrealized)},
            {"wallet": realized + commission, "funding": funding, "unrealized": unrealized},
        ),
    }
    _binance_check_cache = (time.monotonic(), result)
    return result

async def _load_ledger_events(session: AsyncSession) -> Optional[dict]:
    """
    Every event that moves the bot's own ledger -- realized P/L (at close,
    net of the exit fee), entry fees (at fill) and funding (at income time)
    -- plus the ledger's inception. None if no position has ever been opened.
    """
    inception = (await session.execute(text("SELECT MIN(opened_at) FROM positions"))).scalar()
    if inception is None:
        return None
    realized = [(r[0], float(r[1])) for r in (await session.execute(text("""
        SELECT COALESCE(closed_at, updated_at), realized_pnl FROM positions WHERE realized_pnl <> 0
    """))).fetchall()]
    fee_rows = (await session.execute(text("""
        SELECT updated_at, commission_paid, client_order_id LIKE :exit_like AS is_exit
        FROM order_executions WHERE commission_paid > 0
    """), {"exit_like": TradingRepository.EXIT_ORDER_ID_LIKE})).fetchall()
    # `fees` is every commission paid (return attribution's cost figure);
    # only entry fees are separate ledger events -- an exit's fee is already
    # netted into the realized_pnl it booked (see get_entry_commission).
    fees = [(r[0], float(r[1])) for r in fee_rows]
    entry_fees = [(r[0], float(r[1])) for r in fee_rows if not r[2]]
    funding = [(r[0], float(r[1])) for r in (await session.execute(text(
        "SELECT income_time, income FROM funding_fee_events"
    ))).fetchall()]
    # An entry fill's fee is stamped a few ms before its position row's
    # opened_at -- start at the earliest fill so those fees fall inside
    # the window instead of silently shrinking the starting value. Funding
    # is deliberately NOT considered: Binance's funding history can predate
    # every position in this DB (e.g. after a local reset), and those
    # charges belong in the starting value, not the return of these trades.
    inception = min([inception] + [ts for ts, _ in fees])
    positions = [{
        "symbol": r["symbol"],
        "side": r["side"].value if hasattr(r["side"], "value") else r["side"],
        "size": float(r["size"]),
        "entry": float(r["avg_entry_price"]),
        "opened_at": r["opened_at"],
        "closed_at": r["closed_at"],
    } for r in (await session.execute(text(
        f"SELECT p.symbol, p.side, {TRADE_SIZE} AS size, p.avg_entry_price, p.opened_at, p.closed_at "
        f"FROM positions p {ENTRY_QTY_JOIN} WHERE p.opened_at IS NOT NULL"
    ))).mappings().fetchall()]
    return {
        "inception": inception,
        "events": realized + [(ts, -fee) for ts, fee in entry_fees] + funding,
        "fees": fees,
        "funding": funding,
        "positions": positions,
    }


async def _closes_by_symbol(session: AsyncSession, symbols, since, unit: str) -> dict:
    """Last 1m close per `unit` ('hour' or 'day') per symbol since `since` --
    enough to mark positions to market at each point of an equity curve.

    One index lookup per coin and hour/day (the candlesticks primary key
    starts with symbol, timestamp). Reading every 1-minute candle of the
    window and sorting them took 11 s for 1D, 32 s for 1W and 85 s for 1M on
    the 1-vCPU server -- the Dashboard's range buttons looked broken."""
    if not symbols:
        return {}
    step = timedelta(hours=1) if unit == "hour" else timedelta(days=1)
    rows = (await session.execute(text("""
        SELECT s.symbol, c.timestamp, c.close
        FROM unnest(CAST(:symbols AS text[])) AS s(symbol)
        CROSS JOIN generate_series(date_trunc(:unit, CAST(:since AS timestamp)),
                                   date_trunc(:unit, CAST(:now AS timestamp)), CAST(:step AS interval)) AS b(start)
        JOIN LATERAL (
            SELECT timestamp, close FROM candlesticks
            WHERE symbol = s.symbol AND interval = '1m'
              AND timestamp >= GREATEST(b.start, CAST(:since AS timestamp)) AND timestamp < b.start + CAST(:step AS interval)
            ORDER BY timestamp DESC LIMIT 1
        ) c ON TRUE
        ORDER BY s.symbol, c.timestamp
    """), {"unit": unit, "symbols": list(symbols), "since": since, "now": utcnow(), "step": step})).fetchall()
    closes: dict = {}
    for symbol, ts, close in rows:
        closes.setdefault(symbol, []).append((ts, float(close)))
    return closes


async def _ledger_equity_at(session: AsyncSession, ledger: Optional[dict], initial_balance: float, ts) -> float:
    """What the ledger (_load_ledger_events) was worth at `ts`: realized P/L,
    entry fees and funding before it, plus positions open then at their
    price then -- the baseline every "P&L over period X" is measured from."""
    # No shortcut to initial_balance before inception: funding charged
    # before the first trade (e.g. carried over from before a local DB
    # reset) is already in current equity, so it belongs in every
    # baseline too or it shows up as a loss inside each period.
    if ledger is None:
        return initial_balance
    open_then = [p for p in ledger["positions"] if p["opened_at"] <= ts and (p["closed_at"] is None or p["closed_at"] > ts)]
    prices = await _prices_at(session, {p["symbol"] for p in open_then}, ts)
    return ledger_value_at(ts, initial_balance, ledger["events"], open_then, prices)


async def _prices_at(session: AsyncSession, symbols, ts) -> dict:
    """Each symbol's last 1m close at or before ts (looking back at most a
    day), for valuing positions as of that moment."""
    if not symbols:
        return {}
    rows = (await session.execute(text("""
        SELECT DISTINCT ON (symbol) symbol, close
        FROM candlesticks
        WHERE symbol = ANY(:symbols) AND interval = '1m' AND timestamp <= :ts AND timestamp > :floor
        ORDER BY symbol, timestamp DESC
    """), {"symbols": list(symbols), "ts": ts, "floor": ts - timedelta(days=1)})).fetchall()
    return {symbol: float(close) for symbol, close in rows}


async def _marked_series(session: AsyncSession, ledger: dict, start_time, start_value, end_time, end_value, step) -> list:
    """build_daily_series + mark_to_market over the positions open during the window."""
    points = build_daily_series(start_time, start_value, end_time, end_value, ledger["events"], step=step)
    in_window = [p for p in ledger["positions"] if p["opened_at"] < end_time and (p["closed_at"] is None or p["closed_at"] > start_time)]
    unit = "hour" if step < timedelta(days=1) else "day"
    closes = await _closes_by_symbol(session, {p["symbol"] for p in in_window}, start_time - timedelta(days=1), unit)
    return mark_to_market(points, in_window, closes)


async def _display_equity(repo: TradingRepository, cfg: Settings) -> float:
    """The headline "Total Portfolio Value": the real Binance balance in live
    mode (same as /api/portfolio/summary), else the local ledger."""
    if cfg.TRADING_MODE == "live":
        try:
            return await _rest_client.get_total_margin_balance_usd()
        except Exception as e:
            logger.warning(f"Could not fetch live account balance from Binance, falling back to local ledger equity: {e}")
    return await repo.get_current_equity(cfg.INITIAL_PAPER_BALANCE)


_EQUITY_CURVE_RANGES = {
    "1D": timedelta(days=1),
    "1W": timedelta(days=7),
    "1M": timedelta(days=30),
    "1Y": timedelta(days=365),
}
_EQUITY_CURVE_KEYS = (*_EQUITY_CURVE_RANGES, "YTD", "ALL")


def _equity_curve_step(span: timedelta) -> timedelta:
    """Point spacing for the history actually in the window -- a 1Y range
    over two days of trading still gets hourly points, not two."""
    if span <= timedelta(days=2):
        return timedelta(hours=1)
    if span <= timedelta(days=14):
        return timedelta(hours=6)
    return timedelta(days=1)

@app.get("/api/dashboard/equity-curve")
async def get_dashboard_equity_curve(
    session: AsyncSession = Depends(get_db_session),
    cfg:     Settings     = Depends(get_current_settings),
    range_key: str        = Query("1W", alias="range"),
):
    """
    The Dashboard's "Total Portfolio Value" chart. The SHAPE comes from the
    bot's own ledger (P/L events over time); the LEVEL is anchored so the
    last point equals the headline value the card shows -- i.e. each point
    is "today's value minus the P/L earned since then". In live mode the
    headline is the real Binance balance, which differs from the ledger by
    history the ledger can't see (pre-reset trades, transfers), and that
    difference is constant across the window, so the anchoring is exact.
    """
    range_key = range_key.upper() if range_key.upper() in _EQUITY_CURVE_KEYS else "1W"
    repo = TradingRepository(session)
    now = utcnow()
    display_now = await _display_equity(repo, cfg)

    ledger = await _load_ledger_events(session)
    if ledger is None:
        return {"range": range_key, "points": [{"time": now.isoformat() + "Z", "value": display_now}]}

    if range_key == "ALL":
        start_time = ledger["inception"]
    elif range_key == "YTD":
        start_time = max(ledger["inception"], datetime(now.year, 1, 1))
    else:
        start_time = max(ledger["inception"], now - _EQUITY_CURVE_RANGES[range_key])
    step = _equity_curve_step(now - start_time)
    ledger_now = await repo.get_current_equity(cfg.INITIAL_PAPER_BALANCE, use_live_prices=True)
    start_value = cfg.INITIAL_PAPER_BALANCE + sum(d for ts, d in ledger["events"] if ts < start_time)
    offset = display_now - ledger_now
    points = await _marked_series(session, ledger, start_time, start_value, now, ledger_now, step)
    return {
        "range": range_key,
        "points": [{"time": t.isoformat() + "Z", "value": v + offset} for t, v in points],
    }

@app.get("/api/dashboard/overview")
async def get_dashboard_overview(
    session: AsyncSession = Depends(get_db_session),
    cfg:     Settings     = Depends(get_current_settings),
):
    """
    Everything the redesigned Dashboard needs beyond /api/portfolio/summary:
    24h volume, 30-day trade count and fees, open holdings (by symbol, with
    allocation), monthly realized P/L, margin in use vs available, and the
    latest fills, and the realized/unrealized P/L split. Aggregation logic
    lives in analytics/dashboard.py.
    """
    repo = TradingRepository(session)
    now = utcnow()

    volume_24h = float((await session.execute(text("""
        SELECT COALESCE(SUM(filled_quantity * avg_fill_price), 0) FROM order_executions
        WHERE status = 'FILLED' AND updated_at >= :since
    """), {"since": now - timedelta(days=1)})).scalar() or 0.0)
    fees_30d = float((await session.execute(text("""
        SELECT COALESCE(SUM(commission_paid), 0) FROM order_executions WHERE updated_at >= :since
    """), {"since": now - timedelta(days=30)})).scalar() or 0.0)
    trades_30d = (await session.execute(text("""
        SELECT COUNT(*) AS n, COUNT(*) FILTER (WHERE realized_pnl - commission_paid > 0) AS wins
        FROM positions WHERE status = 'CLOSED' AND closed_at >= :since
    """), {"since": now - timedelta(days=30)})).mappings().fetchone()

    open_rows = (await session.execute(text("""
        SELECT p.symbol, p.side, p.size, p.avg_entry_price, COALESCE(bc.leverage, 5.0) AS leverage
        FROM positions p LEFT JOIN bot_configs bc ON bc.bot_id = p.bot_id
        WHERE p.status = 'OPEN'
    """))).mappings().fetchall()
    positions = []
    for r in open_rows:
        mark = await repo.get_live_price(r["symbol"]) or await repo.get_latest_price(r["symbol"])
        side = r["side"].value if hasattr(r["side"], "value") else r["side"]
        positions.append({
            "symbol": r["symbol"], "side": side, "size": float(r["size"]),
            "entry": float(r["avg_entry_price"]), "mark": float(mark) if mark is not None else None,
            "leverage": float(r["leverage"]),
        })
    holdings = summarize_holdings(positions)

    closed_rows = (await session.execute(text("""
        SELECT symbol, realized_pnl - commission_paid AS net_pnl, closed_at
        FROM positions WHERE status = 'CLOSED' AND closed_at IS NOT NULL
    """))).mappings().fetchall()
    closed = [{"symbol": r["symbol"], "net_pnl": float(r["net_pnl"]), "closed_at": r["closed_at"]} for r in closed_rows]
    monthly = summarize_monthly_pnl(closed, now)
    composition = summarize_pnl_composition(closed, positions)

    activity_rows = (await session.execute(text("""
        SELECT symbol, side, leg, filled_quantity, avg_fill_price, updated_at
        FROM order_executions WHERE status = 'FILLED' AND filled_quantity > 0
        ORDER BY updated_at DESC LIMIT 8
    """))).mappings().fetchall()
    activity = [{
        "symbol":   r["symbol"],
        "side":     r["side"].value if hasattr(r["side"], "value") else r["side"],
        "leg":      r["leg"],
        "quantity": float(r["filled_quantity"]),
        "price":    float(r["avg_fill_price"] or 0.0),
        "notional": float(r["filled_quantity"]) * float(r["avg_fill_price"] or 0.0),
        "time":     r["updated_at"].isoformat() + "Z",
    } for r in activity_rows]

    equity = await _display_equity(repo, cfg)
    return {
        "equity":        equity,
        "starting_balance": cfg.INITIAL_PAPER_BALANCE,
        "margin_used":   holdings["total_margin"],
        "available":     equity - holdings["total_margin"],
        "volume_24h":    volume_24h,
        "fees_30d":      fees_30d,
        "trades_30d":    int(trades_30d["n"] or 0),
        "wins_30d":      int(trades_30d["wins"] or 0),
        "holdings":      holdings,
        "monthly":       monthly,
        "pnl_composition": composition,
        "activity":      activity,
    }

_DASHBOARD_PERIODS = {"1D": timedelta(days=1), "1W": timedelta(days=7), "1M": timedelta(days=30), "1Y": timedelta(days=365)}
_DASHBOARD_PERIOD_ALIASES = {"7D": "1W", "30D": "1M"}

@app.get("/api/dashboard/period-stats")
async def get_dashboard_period_stats(
    session: AsyncSession = Depends(get_db_session),
    period: str = "1M",
):
    """
    Closed-trade count (wins = net of fees above zero, same rule as the
    overview's 30-day figures), commission paid and net P&L over 1D, 1W, 1M,
    YTD, 1Y or ALL -- the Dashboard's P&L, Trades and Fees cards each pick
    their own window. P&L is measured like the summary's 24h figure: equity
    now against the ledger's value at the window's start (open positions at
    their price then, fees and funding included), so 1D matches it.
    """
    period = period.upper()
    period = _DASHBOARD_PERIOD_ALIASES.get(period, period)
    now = utcnow()
    if period == "YTD":
        since = datetime(now.year, 1, 1)
    elif period == "ALL":
        since = datetime(1970, 1, 1)
    else:
        period = period if period in _DASHBOARD_PERIODS else "1M"
        since = now - _DASHBOARD_PERIODS[period]

    trades = (await session.execute(text("""
        SELECT COUNT(*) AS n, COUNT(*) FILTER (WHERE realized_pnl - commission_paid > 0) AS wins
        FROM positions WHERE status = 'CLOSED' AND closed_at >= :since
    """), {"since": since})).mappings().fetchone()
    # Split by leg: an entry pays its fee the moment it fills, so a window
    # with open positions but no closes shows fees and zero trades.
    fee_rows = (await session.execute(text("""
        SELECT client_order_id LIKE :exit_like AS is_exit,
               COALESCE(SUM(commission_paid), 0) AS fees,
               COUNT(*) FILTER (WHERE filled_quantity > 0) AS fills
        FROM order_executions WHERE updated_at >= :since
        GROUP BY 1
    """), {"since": since, "exit_like": TradingRepository.EXIT_ORDER_ID_LIKE})).mappings().fetchall()
    by_leg = {bool(r["is_exit"]): r for r in fee_rows}
    entry, exit_ = by_leg.get(False), by_leg.get(True)
    entry_fees = float(entry["fees"]) if entry else 0.0
    exit_fees = float(exit_["fees"]) if exit_ else 0.0
    open_positions = (await session.execute(text(
        "SELECT COUNT(*) FROM positions WHERE status = 'OPEN'"
    ))).scalar() or 0
    n, wins = int(trades["n"] or 0), int(trades["wins"] or 0)
    initial_balance = settings.INITIAL_PAPER_BALANCE
    current_equity = await TradingRepository(session).get_current_equity(initial_balance)
    start_equity = await _ledger_equity_at(session, await _load_ledger_events(session), initial_balance, since)
    pnl = current_equity - start_equity
    return {
        "period": period, "since": since.isoformat() + "Z", "trades": n, "wins": wins, "losses": n - wins,
        "pnl": round(pnl, 2), "pnl_pct": round(pnl / start_equity * 100, 2) if start_equity else 0.0,
        "open_positions": int(open_positions),
        "fees": entry_fees + exit_fees,
        "entry_fees": entry_fees, "entry_fills": int(entry["fills"]) if entry else 0,
        "exit_fees": exit_fees, "exit_fills": int(exit_["fills"]) if exit_ else 0,
    }

@app.get("/api/portfolio/analytics")
async def get_portfolio_analytics(
    session: AsyncSession = Depends(get_db_session),
    cfg:     Settings     = Depends(get_current_settings),
    days:    int | None   = None,
):
    """
    Portfolio-level performance for the Portfolio Analytics tab: growth vs
    Bitcoin and a 60/40 BTC/ETH index, return and risk ratios, monthly
    returns, and return attribution. `days` limits it to the last N days;
    omitted means since the first trade.

    Values come from the bot's own ledger -- starting balance + realized
    P/L - fees + funding, plus unrealized P/L at "now" -- the same basis as
    TradingRepository.get_current_equity, NOT the real Binance balance
    (which also carries testnet history from before any local reset, so it
    can't be used to measure these trades' returns). The math lives in
    analytics/portfolio_analytics.py.
    """
    ledger = await _load_ledger_events(session)
    if ledger is None:
        return {"empty": True}

    now = utcnow()
    inception, events = ledger["inception"], ledger["events"]
    start_time = max(inception, now - timedelta(days=days)) if days else inception
    repo = TradingRepository(session)
    end_value = await repo.get_current_equity(cfg.INITIAL_PAPER_BALANCE, use_live_prices=True)
    start_value = cfg.INITIAL_PAPER_BALANCE + sum(d for ts, d in events if ts < start_time)
    points = await _marked_series(session, ledger, start_time, start_value, now, end_value, timedelta(days=1))

    in_window = lambda ts: start_time <= ts < now
    fees = sum(fee for ts, fee in ledger["fees"] if in_window(ts))
    funding = sum(income for ts, income in ledger["funding"] if in_window(ts))

    # One close per hour is plenty to value daily points, and keeps a
    # multi-month window from pulling hundreds of thousands of 1m candles.
    async def hourly_closes(symbol: str):
        rows = (await session.execute(text("""
            SELECT DISTINCT ON (date_trunc('hour', timestamp)) timestamp, close
            FROM candlesticks
            WHERE symbol = :symbol AND interval = '1m' AND timestamp >= :since
            ORDER BY date_trunc('hour', timestamp), timestamp DESC
        """), {"symbol": symbol, "since": start_time - timedelta(days=1)})).fetchall()
        return [(r[0], float(r[1])) for r in rows]

    result = compute_portfolio_analytics(
        points, await hourly_closes("BTCUSDT"), await hourly_closes("ETHUSDT"), fees, funding,
    )
    result["meta"] = {
        "days": days,
        "inception": inception.isoformat() + "Z",
        "starting_balance": cfg.INITIAL_PAPER_BALANCE,
    }
    return result

@app.get("/api/orders")
async def get_orders(session: AsyncSession = Depends(get_db_session), bot_id: int | None = None):
    try:
        # A bot-scoped request (Bot Center's "View Details") wants that
        # bot's full recent history, not just whatever fits in the
        # portfolio-wide 50-row cap.
        limit = 200 if bot_id is not None else 50
        query = """
            SELECT oe.id, oe.symbol, oe.side, oe.order_type, oe.price, oe.avg_fill_price,
                   oe.quantity, oe.filled_quantity, oe.status, oe.created_at as timestamp,
                   oe.client_order_id, p.realized_pnl as position_realized_pnl
            FROM order_executions oe
            LEFT JOIN positions p ON oe.position_id = p.id
        """
        params = {"limit": limit}
        if bot_id is not None:
            query += " WHERE oe.bot_id = :bot_id"
            params["bot_id"] = bot_id
        query += " ORDER BY oe.created_at DESC LIMIT :limit"

        result = await session.execute(text(query), params)
        orders = []
        for row in result.mappings().fetchall():
            display_price = float(row["avg_fill_price"] or row["price"])
            total_val  = display_price * float(row["quantity"])
            status     = row["status"].capitalize()
            filled_pct = round((float(row["filled_quantity"] or 0) / float(row["quantity"])) * 100) if row["quantity"] else 0

            # P&L only exists on the order that actually closed a position —
            # an entry order, or a bracket that never fired (Expired), has
            # none. Exit/bracket orders follow the NXS_EXIT_<position_id>_*
            # client_order_id convention used everywhere else in this
            # codebase (order_manager.py's IdempotencyKeyGenerator), which
            # is how we tell an exit apart from an entry sharing the same
            # position_id.
            is_exit_order = (row["client_order_id"] or "").startswith("NXS_EXIT_")
            pnl = None
            if is_exit_order and row["status"] == "FILLED" and row["position_realized_pnl"] is not None:
                pnl = float(row["position_realized_pnl"])

            orders.append({
                "id":        row["id"],
                # Sent as UTC ISO-8601 (created_at is stored via utcnow())
                # and formatted client-side in the viewer's local timezone — matching
                # how Binance's own UI displays order times — rather than pre-formatted
                # here, which previously baked in UTC regardless of who was looking.
                "timestamp": row["timestamp"].isoformat() + "Z" if row["timestamp"] else None,
                "pair":      row["symbol"],
                "icon":      "bg-indigo-500",
                "type":      row["order_type"].capitalize(),
                "side":      row["side"].upper(),
                "price":     f"${display_price:,.2f}",
                "amount":    f"{float(row['quantity'])}",
                "filledPct": filled_pct,
                "total":     f"${total_val:,.2f}",
                "status":    status,
                "pnl":       round(pnl, 2) if pnl is not None else None,
            })
        return orders
    except Exception as e:
        logger.error(f"Failed to fetch orders: {e}")
        return []

def _signal_filters(
    range_key: str, date_from: Optional[str], date_to: Optional[str], symbol: Optional[str], strategy: Optional[str],
    side: Optional[str], conf_min: float, conf_max: float, status: Optional[str], search: Optional[str],
) -> "signal_analytics.SignalFilters":
    """Window + filters for Signal Analytics. Ranges are UTC days:
    TODAY, YESTERDAY, 7D, 30D, 90D, or CUSTOM with date_from/date_to
    (YYYY-MM-DD, inclusive)."""
    now = utcnow()
    midnight = datetime(now.year, now.month, now.day)
    key = (range_key or "7D").upper()
    if key == "TODAY":
        since, until = midnight, now + timedelta(seconds=1)
    elif key == "YESTERDAY":
        since, until = midnight - timedelta(days=1), midnight
    elif key == "CUSTOM":
        try:
            since = datetime.strptime(date_from, "%Y-%m-%d") if date_from else midnight - timedelta(days=6)
            until = (datetime.strptime(date_to, "%Y-%m-%d") + timedelta(days=1)) if date_to else now + timedelta(seconds=1)
        except ValueError:
            raise HTTPException(status_code=400, detail="Custom dates must be YYYY-MM-DD.")
        if until <= since:
            raise HTTPException(status_code=400, detail="The end date must be on or after the start date.")
    else:
        days = {"7D": 7, "30D": 30, "90D": 90}.get(key, 7)
        since, until = now - timedelta(days=days), now + timedelta(seconds=1)
    return signal_analytics.SignalFilters(
        since=since, until=until, symbol=(symbol or "").upper() or None, strategy=strategy or None,
        side=(side or "").upper() or None, conf_min=max(0.0, min(conf_min, 100.0)) / 100.0,
        conf_max=max(0.0, min(conf_max, 100.0)) / 100.0, status=(status or "").lower() or None, search=search or None,
    )


@app.get("/api/signal-analytics")
async def get_signal_analytics(
    session: AsyncSession = Depends(get_db_session),
    range_key: str = Query("7D", alias="range"),
    date_from: Optional[str] = Query(None, alias="from"),
    date_to: Optional[str] = Query(None, alias="to"),
    symbol: Optional[str] = None, strategy: Optional[str] = None, side: Optional[str] = None,
    conf_min: float = 0.0, conf_max: float = 100.0, status: Optional[str] = None, search: Optional[str] = None,
):
    """
    Signal Analytics overview: KPIs, a per-coin breakdown and the
    confidence distribution for every stored signal matching the filters.
    Aggregation and status rules live in analytics/signal_analytics.py.
    """
    f = _signal_filters(range_key, date_from, date_to, symbol, strategy, side, conf_min, conf_max, status, search)
    data = await signal_analytics.overview(session, f)
    return {"range": range_key.upper(), "since": f.since.isoformat() + "Z", "until": f.until.isoformat() + "Z", **data}


@app.get("/api/signal-analytics/{symbol}")
async def get_signal_analytics_coin(
    symbol: str,
    session: AsyncSession = Depends(get_db_session),
    range_key: str = Query("7D", alias="range"),
    date_from: Optional[str] = Query(None, alias="from"),
    date_to: Optional[str] = Query(None, alias="to"),
    strategy: Optional[str] = None, side: Optional[str] = None,
    conf_min: float = 0.0, conf_max: float = 100.0, status: Optional[str] = None,
    limit: int = 50, offset: int = 0,
):
    """One coin's KPIs, signal/confidence trend and signal history (newest first, paginated)."""
    f = _signal_filters(range_key, date_from, date_to, symbol, strategy, side, conf_min, conf_max, status, None)
    return await signal_analytics.coin_detail(session, f, limit=max(1, min(limit, 500)), offset=max(0, offset))


@app.get("/api/confidence-analysis")
async def get_confidence_analysis(
    session: AsyncSession = Depends(get_db_session),
    range_key: str = Query("7D", alias="range"),
    date_from: Optional[str] = Query(None, alias="from"),
    date_to: Optional[str] = Query(None, alias="to"),
    symbol: Optional[str] = None, strategy: Optional[str] = None, side: Optional[str] = None,
    edges: Optional[str] = None, thresholds: Optional[str] = None,
    min_n: int = Query(confidence_analysis.DEFAULT_MIN_N, ge=1, le=10000),
):
    """
    Confidence vs Outcome: actual results of executed signals grouped by
    confidence range and by minimum-confidence threshold, time to outcome,
    and whether confidence relates to results at all. `edges` and
    `thresholds` are comma-separated percents. Rules (open trades, sample
    sizes, ranges) are in analytics/confidence_analysis.py.
    """
    f = _signal_filters(range_key, date_from, date_to, symbol, strategy, side, 0.0, 100.0, None, None)
    band_edges = confidence_analysis.parse_levels(edges, confidence_analysis.DEFAULT_EDGES)
    if len(band_edges) < 2:
        raise HTTPException(status_code=400, detail="Confidence ranges need at least two edges, e.g. 50,80,100.")
    levels = confidence_analysis.parse_levels(thresholds, confidence_analysis.DEFAULT_THRESHOLDS)
    data = await confidence_analysis.load(session, f, band_edges, levels, min_n, utcnow())
    return {"range": range_key.upper(), "since": f.since.isoformat() + "Z", "until": f.until.isoformat() + "Z", **data}


_SPARKLINE_CACHE: dict = {"at": 0.0, "points": None, "data": None}
_SPARKLINE_TTL_SECONDS = 30


@app.get("/api/positions/sparklines")
async def get_position_sparklines(
    session: AsyncSession = Depends(get_db_session),
    points: int = Query(60, ge=10, le=240),
):
    """
    Each open position's price since it opened, for the performance graph on
    its card: the stored 1-minute closes in `points` equal time buckets (the
    last close of each), oldest first, as {position_id: [[epoch_ms, close],
    ...]}. The card appends the live mark itself. Cached for 30 s -- every
    open card asks at once.
    """
    now_mono = time.monotonic()
    cache = _SPARKLINE_CACHE
    if cache["data"] is not None and cache["points"] == points and now_mono - cache["at"] < _SPARKLINE_TTL_SECONDS:
        return cache["data"]
    rows = (await session.execute(text("""
        SELECT p.id, b.bucket, b.close
        FROM positions p
        CROSS JOIN LATERAL (
            SELECT date_bin(make_interval(secs => GREATEST(60, EXTRACT(EPOCH FROM (:now - p.opened_at)) / :points)),
                            c.timestamp, p.opened_at) AS bucket,
                   (array_agg(c.close ORDER BY c.timestamp DESC))[1] AS close
            FROM candlesticks c
            WHERE c.symbol = p.symbol AND c.interval = '1m' AND c.timestamp >= p.opened_at
            GROUP BY 1
        ) b
        WHERE p.status = 'OPEN'
        ORDER BY p.id, b.bucket
    """), {"now": utcnow(), "points": points})).fetchall()
    data: dict = {}
    for position_id, bucket, close in rows:
        data.setdefault(str(position_id), []).append([to_epoch_ms(bucket), float(close)])
    cache.update(at=now_mono, points=points, data=data)
    return data


# Positions tab trend window -> bucket size (seconds).


async def _bucket_closes(session, symbols, buckets, since) -> dict:
    """{symbol: {bucket_end: close}}: each coin's last candle close in each
    bucket (since or the previous bucket end, bucket end] -- a candle's
    timestamp is its close time. One index lookup per coin and bucket (the
    candlesticks primary key starts with symbol, timestamp): reading every
    1-minute candle of the window and sorting them took ~28 s for 7 days of
    50 coins on the 1-vCPU server, re-run every minute while the Positions
    tab was open."""
    starts = [since] + list(buckets[:-1])
    closes: dict = {}
    for r in (await session.execute(text("""
        SELECT s.symbol, w.e, c.close
        FROM unnest(CAST(:symbols AS text[])) AS s(symbol)
        CROSS JOIN unnest(CAST(:starts AS timestamp[]), CAST(:ends AS timestamp[])) AS w(s, e)
        JOIN LATERAL (
            SELECT close FROM candlesticks
            WHERE symbol = s.symbol AND timestamp > w.s AND timestamp <= w.e
            ORDER BY timestamp DESC LIMIT 1
        ) c ON TRUE
    """), {"symbols": list(symbols), "starts": starts, "ends": list(buckets)})).fetchall():
        closes.setdefault(r[0], {})[r[1]] = float(r[2])
    return closes


@app.get("/api/positions/trend")
async def get_positions_trend(
    session: AsyncSession = Depends(get_db_session),
    range_key: str = Query("24H", alias="range"),
):
    """
    Open-position count, notional and combined unrealized P/L over a range
    -- 24H (15-minute buckets), 7D (2-hour), 1M, YTD, 1Y or ALL (sized to
    at most ~120 points; ALL from the first position) -- rebuilt from
    position open/close times and 1-minute candle closes, for the Positions
    tab's trend chart and KPI sparklines. Also reports how many positions
    opened in the window. The math is in analytics/positions_trend.py.
    Positions a Reset Account archived are not included.
    """
    range_key = range_key.upper() if range_key.upper() in TREND_RANGES else "24H"
    now = utcnow()
    first_opened = None
    if range_key == "ALL":
        first_opened = (await session.execute(text("SELECT MIN(opened_at) FROM positions"))).scalar()
    since, step = trend_window(range_key, now, first_opened)

    rows = (await session.execute(text("""
        SELECT p.symbol, p.side, p.avg_entry_price, p.opened_at, p.closed_at,
               COALESCE(entry.qty, p.size) AS size
        FROM positions p
        LEFT JOIN LATERAL (
            SELECT SUM(e.filled_quantity) AS qty FROM order_executions e
            WHERE e.position_id = p.id AND e.leg = 'ENTRY' AND e.status = 'FILLED'
        ) entry ON TRUE
        WHERE p.opened_at IS NOT NULL AND p.opened_at <= :now
          AND (p.closed_at IS NULL OR p.closed_at > :since)
          AND CAST(p.status AS TEXT) IN ('OPEN', 'CLOSED')
    """), {"now": now, "since": since})).mappings().fetchall()
    positions = [{
        "symbol": r["symbol"], "side": r["side"].value if hasattr(r["side"], "value") else r["side"],
        "size": float(r["size"] or 0.0), "entry": float(r["avg_entry_price"]),
        "opened_at": r["opened_at"], "closed_at": r["closed_at"],
    } for r in rows]
    symbols = sorted({p["symbol"] for p in positions})

    buckets = bucket_ends(since, now, step)
    closes: dict = {}
    initial: dict = {}
    if symbols:
        closes = await _bucket_closes(session, symbols, buckets, since)
        for r in (await session.execute(text("""
            SELECT s.symbol, c.close FROM unnest(CAST(:symbols AS text[])) AS s(symbol)
            JOIN LATERAL (
                SELECT close FROM candlesticks WHERE symbol = s.symbol AND timestamp <= :since
                ORDER BY timestamp DESC LIMIT 1
            ) c ON TRUE
        """), {"symbols": symbols, "since": since})).fetchall():
            initial[r[0]] = float(r[1])

    points = build_positions_trend(positions, closes, buckets, initial)
    return {
        "range": range_key,
        "since": since.isoformat() + "Z",
        "points": points,
        "opened_in_range": sum(1 for p in positions if p["opened_at"] >= since),
        "notional_change_pct": change_pct(points, "notional"),
    }


@app.get("/api/positions")
async def get_active_positions(
    session: AsyncSession = Depends(get_db_session),
    cfg:     Settings     = Depends(get_current_settings),
):
    """
    Reads the real position ledger (positions table, status=OPEN) rather
    than deriving exposure from order_executions summed across every
    status — the old query counted NEW/REJECTED/CANCELED quantities as
    if they were live exposure.
    """
    # In live mode, bot_configs.leverage is just what the dashboard *asked*
    # for — the account's actual per-symbol leverage on Binance can differ
    # (e.g. set manually, or changed outside this app) and that's what
    # actually determines margin. /fapi/v2/positionRisk returns Binance's
    # real leverage per symbol, so prefer it over the DB value whenever we
    # can reach it; paper mode has no real account to ask, so it always
    # uses the configured value.
    live_leverage_by_symbol: dict = {}
    if cfg.TRADING_MODE == "live":
        try:
            risk_rows = await _rest_client.get_positions()
            # > 0 guard: real leverage can never be 0 for an actual position
            # (minimum is 1x) -- confirmed live, Binance's testnet started
            # reporting "0" for every currently-open position's leverage
            # (likely an artifact of the earlier account reset), which
            # otherwise overrode the correct DB-configured value and made
            # the dashboard show "Margin (0x)" / a divide-by-zero $Infinity.
            # Treat a non-positive value the same as missing: fall back to
            # bot_configs.leverage instead of trusting it.
            live_leverage_by_symbol = {
                row["symbol"]: float(row["leverage"])
                for row in risk_rows
                if row.get("leverage") is not None and float(row["leverage"]) > 0
            }
        except Exception as e:
            logger.warning(f"Could not fetch live leverage from Binance, falling back to configured values: {e}")

    try:
        result = await session.execute(text("""
            SELECT p.id, p.bot_id, p.strategy_id, p.symbol, p.side, p.size, p.avg_entry_price,
                   p.take_profit_price, p.stop_loss_price, p.opened_at,
                   p.close_requested, p.close_limit_price, p.pending_take_profit_price, p.pending_stop_loss_price,
                   p.exit_edit_errors,
                   COALESCE(bc.leverage, 5.0) AS leverage
            FROM positions p
            LEFT JOIN bot_configs bc ON bc.bot_id = p.bot_id
            WHERE p.status = 'OPEN'
            ORDER BY p.opened_at DESC
        """))
        positions = []
        for row in result.mappings().fetchall():
            price_row = await session.execute(text("""
                SELECT close FROM candlesticks WHERE symbol = :symbol ORDER BY timestamp DESC LIMIT 1
            """), {"symbol": row["symbol"]})
            mark = price_row.scalar()
            mark_price = float(mark) if mark is not None else float(row["avg_entry_price"])

            entry = float(row["avg_entry_price"])
            size = float(row["size"])
            is_long = row["side"] == "LONG"
            unrealized = (mark_price - entry) * size if is_long else (entry - mark_price) * size

            positions.append({
                # net_qty/avg_entry: field names the existing dashboard
                # (apps/frontend/react-dashboard-light.html) already reads
                # and derives long/short from the sign of net_qty itself.
                "symbol":          row["symbol"],
                "net_qty":         size if is_long else -size,
                "avg_entry":       entry,
                # Additional fields for future dashboard use / API consumers.
                "id":              row["id"],
                "bot_id":          row["bot_id"],
                "strategy_id":     row["strategy_id"],
                "side":            row["side"],
                "size":            size,
                "avg_entry_price": entry,
                "mark_price":      mark_price,
                "unrealized_pnl":  round(unrealized, 4),
                "take_profit":     row["take_profit_price"],
                "stop_loss":       row["stop_loss_price"],
                "opened_at":       row["opened_at"].strftime("%b %d, %H:%M") if row["opened_at"] else None,
                "opened_at_iso":   row["opened_at"].isoformat() + "Z" if row["opened_at"] else None,
                "leverage":        live_leverage_by_symbol.get(row["symbol"], float(row["leverage"])),
                "status":          "OPEN",
                # True from the moment "Market Close"/"Limit Close" is
                # clicked until the position actually closes -- see
                # _poll_manual_close_requests's own docstring in
                # apps/worker/trading_engine.py. A market close usually
                # clears this within seconds; a limit close can leave it
                # true for as long as the resting order takes to fill.
                "close_requested": bool(row["close_requested"]),
                "close_limit_price": float(row["close_limit_price"]) if row["close_limit_price"] is not None else None,
                # Non-null from the moment "Edit Take Profit" is submitted
                # until the worker's _poll_take_profit_update_requests
                # actually replaces the resting order -- usually clears
                # within a few seconds, see OrderManager.update_take_profit.
                "pending_take_profit_price": float(row["pending_take_profit_price"]) if row["pending_take_profit_price"] is not None else None,
                # Same as pending_take_profit_price above, but for "Edit
                # Stop Loss" / OrderManager.update_stop_loss.
                "pending_stop_loss_price": float(row["pending_stop_loss_price"]) if row["pending_stop_loss_price"] is not None else None,
                # Why the last take-profit/stop-loss edit was refused, per leg
                # ("TP"/"SL": {message, code, price, at}) -- see
                # OrderManager._record_exit_edit_failure.
                "exit_edit_errors": row["exit_edit_errors"] or {},
            })

        # Entry orders submitted but not yet confirmed filled -- a real,
        # visible window in live mode (network round-trip to Binance),
        # near-instant in paper mode. No positions row exists for these
        # yet (that only gets created from a FILLED execution report --
        # see OrderManager.on_execution_report), so without this they were
        # invisible on the dashboard between "bot decided to trade" and
        # "fill confirmed", indistinguishable from the bot doing nothing.
        # position_id IS NULL rules out a bracket exit order (which is
        # always tied to the position it would close, and also always has
        # a NXS_EXIT_ client_order_id -- see is_exit_order in
        # get_recent_orders above); PENDING_NEW/NEW/PARTIALLY_FILLED are
        # the only statuses that precede either FILLED or a terminal
        # cancel/reject.
        pending_rows = await session.execute(text("""
            SELECT o.id, o.bot_id, o.strategy_id, o.symbol, o.side, o.quantity, o.price,
                   o.status, o.created_at, o.override_take_profit_price, o.override_stop_loss_price,
                   COALESCE(bc.leverage, 5.0) AS leverage, COALESCE(bc.stop_loss_enabled, TRUE) AS stop_loss_enabled
            FROM order_executions o
            LEFT JOIN bot_configs bc ON bc.bot_id = o.bot_id
            WHERE o.position_id IS NULL
              AND o.status IN ('PENDING_NEW', 'NEW', 'PARTIALLY_FILLED')
              AND o.client_order_id NOT LIKE 'NXS_EXIT_%'
            ORDER BY o.created_at DESC
        """))
        for row in pending_rows.mappings().fetchall():
            price_row = await session.execute(text("""
                SELECT close FROM candlesticks WHERE symbol = :symbol ORDER BY timestamp DESC LIMIT 1
            """), {"symbol": row["symbol"]})
            mark = price_row.scalar()
            requested_price = float(row["price"]) if row["price"] is not None else None
            mark_price = float(mark) if mark is not None else requested_price
            qty = float(row["quantity"])
            is_long = row["side"] == "BUY"

            positions.append({
                "symbol":          row["symbol"],
                "net_qty":         qty if is_long else -qty,
                "avg_entry":       requested_price,
                "id":              f"pending-{row['id']}",
                "bot_id":          row["bot_id"],
                "strategy_id":     row["strategy_id"],
                "side":            "LONG" if is_long else "SHORT",
                "size":            qty,
                "avg_entry_price": requested_price,
                "mark_price":      mark_price,
                "unrealized_pnl":  None,
                "take_profit":     row["override_take_profit_price"],
                # The strategy always suggests a stop, but the OMS drops it at
                # fill time when the bot has stop-loss turned off -- showing it
                # here made a disabled stop look armed.
                "stop_loss":       row["override_stop_loss_price"] if row["stop_loss_enabled"] else None,
                "stop_loss_enabled": bool(row["stop_loss_enabled"]),
                "opened_at":       row["created_at"].strftime("%b %d, %H:%M") if row["created_at"] else None,
                "opened_at_iso":   row["created_at"].isoformat() + "Z" if row["created_at"] else None,
                "leverage":        live_leverage_by_symbol.get(row["symbol"], float(row["leverage"])),
                "status":          "PENDING",
                "order_status":    row["status"],
                # An entry order still awaiting fill confirmation isn't a
                # position yet, so "closing" doesn't apply -- always False.
                "close_requested": False,
                "close_limit_price": None,
                "pending_take_profit_price": None,
                "pending_stop_loss_price": None,
            })
        return positions
    except Exception as e:
        logger.error(f"Position fetch failed: {e}")
        return []

@app.post("/api/positions/{position_id}/close", dependencies=[Depends(verify_api_key)])
async def request_close_position(
    position_id: int,
    body: ClosePositionRequest = ClosePositionRequest(),
    session: AsyncSession = Depends(get_db_session),
):
    """
    Requests a close of one open position — market (default) or, with
    body.limit_price set, a reduce-only LIMIT order resting at that price
    instead. Previously the dashboard's "Market Close Position" button
    was an unwired placeholder ("Requires Phase 4 API Keys") left over
    from before the live-trading rewrite — this is the real
    implementation. The API process doesn't hold the live broker
    connection or position store (the trading engine worker process
    does), so — same pattern as bot start/pause/stop and the emergency
    kill switch — this just flags the position (and the desired limit
    price, if any) in the DB; the worker's _poll_manual_close_requests
    picks it up within a few seconds and actually places the order.
    """
    repo = TradingRepository(session)
    found = await repo.request_position_close(position_id, limit_price=body.limit_price)
    if not found:
        raise HTTPException(status_code=404, detail="No open position with that id.")
    message = (
        f"Limit close order at ${body.limit_price:,.4f} will be placed within a few seconds."
        if body.limit_price is not None
        else "Position will be closed at market within a few seconds."
    )
    return {
        "status": "close_requested",
        "message": message,
    }

async def _refuse_wrong_side_exit_price(session: AsyncSession, position_id: int, leg: str, new_price: float) -> None:
    """400 when a new take-profit/stop-loss is on the wrong side of the
    current price (see exit_price_problem), before the request is queued.
    With no open position or no fresh price this passes; the trading engine
    checks again before sending anything."""
    row = (await session.execute(text(
        "SELECT symbol, CAST(side AS TEXT) AS side FROM positions WHERE id = :id AND status = 'OPEN'"
    ), {"id": position_id})).mappings().fetchone()
    if row is None:
        return
    current = await TradingRepository(session).get_live_price(row["symbol"])
    problem = exit_price_problem(leg, row["side"] == "LONG", new_price, current)
    if problem:
        raise HTTPException(status_code=400, detail=problem)

@app.post("/api/positions/{position_id}/take-profit", dependencies=[Depends(verify_api_key)])
async def request_take_profit_update(
    position_id: int,
    body: TakeProfitUpdatePayload,
    session: AsyncSession = Depends(get_db_session),
):
    """
    Requests a new take-profit price for one open position. Same bridging
    pattern as request_close_position: the API process doesn't hold the
    live broker connection or position store, so this just flags the
    position in the DB; the worker's _poll_take_profit_update_requests
    picks it up within a few seconds and actually cancels the resting
    TAKE_PROFIT_MARKET order and replaces it at the new price on Binance
    (or the paper broker, in paper mode).
    """
    await _refuse_wrong_side_exit_price(session, position_id, "TP", body.take_profit_price)
    repo = TradingRepository(session)
    found = await repo.request_take_profit_update(position_id, new_price=body.take_profit_price)
    if not found:
        raise HTTPException(status_code=404, detail="No open position with that id.")
    return {
        "status": "take_profit_update_requested",
        "message": f"Take-profit will be moved to ${body.take_profit_price:,.4f} within a few seconds.",
    }

@app.post("/api/positions/{position_id}/stop-loss", dependencies=[Depends(verify_api_key)])
async def request_stop_loss_update(
    position_id: int,
    body: StopLossUpdatePayload,
    session: AsyncSession = Depends(get_db_session),
):
    """
    Requests a new stop-loss price for one open position. Same bridging
    pattern as request_take_profit_update: the API process doesn't hold
    the live broker connection or position store, so this just flags the
    position in the DB; the worker's _poll_stop_loss_update_requests
    picks it up within a few seconds and actually cancels the resting
    STOP_MARKET order and replaces it at the new price on Binance (or the
    paper broker, in paper mode).
    """
    await _refuse_wrong_side_exit_price(session, position_id, "SL", body.stop_loss_price)
    repo = TradingRepository(session)
    found = await repo.request_stop_loss_update(position_id, new_price=body.stop_loss_price)
    if not found:
        raise HTTPException(status_code=404, detail="No open position with that id.")
    return {
        "status": "stop_loss_update_requested",
        "message": f"Stop-loss will be moved to ${body.stop_loss_price:,.4f} within a few seconds.",
    }

@app.get("/api/untracked-positions")
async def list_untracked_positions(session: AsyncSession = Depends(get_db_session)):
    """
    Positions Binance holds on coins where the bot's ledger has none (see
    TradingEngine._check_untracked_positions). Marked to the latest live
    price when there is one.
    """
    rows = (await session.execute(text("""
        SELECT u.symbol, u.quantity, u.entry_price, u.first_seen_at, u.last_seen_at, u.close_requested, u.close_error,
               lp.price AS mark_price
        FROM untracked_positions u
        LEFT JOIN live_prices lp ON lp.symbol = u.symbol
        ORDER BY u.first_seen_at
    """))).mappings().fetchall()
    result = []
    for r in rows:
        qty, entry, mark = float(r["quantity"]), r["entry_price"], r["mark_price"]
        unrealized = (float(mark) - float(entry)) * qty if mark is not None and entry is not None else None
        result.append({
            "symbol": r["symbol"],
            "side": "LONG" if qty > 0 else "SHORT",
            "quantity": abs(qty),
            "entry_price": float(entry) if entry is not None else None,
            "mark_price": float(mark) if mark is not None else None,
            "notional": abs(qty) * float(mark if mark is not None else (entry or 0)),
            "unrealized_pnl": round(unrealized, 4) if unrealized is not None else None,
            "first_seen_at": _iso(r["first_seen_at"]),
            "last_seen_at": _iso(r["last_seen_at"]),
            "close_requested": bool(r["close_requested"]),
            "close_error": r["close_error"],
        })
    return result


@app.post("/api/untracked-positions/{symbol}/close", dependencies=[Depends(verify_api_key)])
async def close_untracked_position(symbol: str, session: AsyncSession = Depends(get_db_session)):
    """Asks the engine to close an untracked position with a reduce-only market order."""
    result = await session.execute(text("""
        UPDATE untracked_positions SET close_requested = TRUE, close_error = NULL WHERE symbol = :symbol
    """), {"symbol": symbol.upper()})
    await session.commit()
    if result.rowcount == 0:
        raise HTTPException(status_code=404, detail="Binance no longer shows an untracked position on that coin.")
    return {"status": "close_requested", "message": f"Closing {symbol.upper()} at market within a few seconds."}


@app.post("/api/positions/{position_id}/exit-edit-error/{leg}/dismiss", dependencies=[Depends(verify_api_key)])
async def dismiss_exit_edit_error(position_id: int, leg: str, session: AsyncSession = Depends(get_db_session)):
    """Hides the notice for a refused take-profit (TP) or stop-loss (SL) edit."""
    if leg not in ("TP", "SL"):
        raise HTTPException(status_code=400, detail="leg must be TP or SL.")
    if not await TradingRepository(session).dismiss_exit_edit_error(position_id, leg):
        raise HTTPException(status_code=404, detail="No position with that id.")
    return {"status": "dismissed"}

class CloseAllPayload(BaseModel):
    confirm: str
    # "reset_account" when the Reset Account wizard asks for it.
    source: str = "dashboard"


async def _request_emergency(session: AsyncSession, action: str, source: str) -> int:
    """
    Records a halt/close-all request (risk/emergency_events.py) and marks
    every bot Stopped in the same commit, so nothing quietly resumes when
    trading is later resumed -- restarting bots stays a deliberate choice.
    A database failure is reported, never swallowed: the old endpoint
    returned "activated" even when the flag write had failed.
    """
    try:
        await session.execute(text("""
            INSERT INTO bot_status (bot_id, status, updated_at)
            SELECT id, 'Stopped', NOW() FROM bots
            ON CONFLICT (bot_id) DO UPDATE SET status = 'Stopped', updated_at = EXCLUDED.updated_at
        """))
        return await emergency_events.request_action(session, action, source)
    except Exception as e:
        await session.rollback()
        logger.error(f"Couldn't record the emergency {action} request: {e}")
        raise HTTPException(
            status_code=503,
            detail="Couldn't save the emergency stop: the database didn't respond. Nothing changed. Try again.",
        )


@app.post("/api/emergency-stop")
async def trigger_emergency_stop(
    session: AsyncSession = Depends(get_db_session),
    _local:  None        = Depends(verify_local_access),
    _key:    None        = Depends(verify_api_key),
):
    """Stops new entries. Open positions and their take-profit/stop-loss orders stay in place."""
    logger.critical("Emergency stop (stop new entries) requested via API.")
    event_id = await _request_emergency(session, emergency_events.HALT, "dashboard")
    return {
        "status":   "entries_stopped",
        "event_id": event_id,
        "message":  "New entries are stopped. Open positions and their orders stay in place.",
    }


@app.post("/api/emergency/close-all")
async def trigger_close_all(
    payload: CloseAllPayload,
    session: AsyncSession = Depends(get_db_session),
    _local:  None        = Depends(verify_local_access),
    _key:    None        = Depends(verify_api_key),
):
    """Stops new entries, then closes every open position at market."""
    if payload.confirm.strip().upper() != "CLOSE":
        raise HTTPException(status_code=400, detail="Type CLOSE to confirm.")
    if payload.source not in ("dashboard", "reset_account"):
        raise HTTPException(status_code=400, detail="Unknown source.")
    logger.critical(f"Emergency close-all requested via API ({payload.source}).")
    event_id = await _request_emergency(session, emergency_events.CLOSE_ALL, payload.source)
    return {
        "status":   "close_all_requested",
        "event_id": event_id,
        "message":  "New entries are stopped and every position is being closed.",
    }


_ENGINE_STALE_SECONDS = 30
_RECONCILE_STALE_SECONDS = 120
# Warm-up (~60 s) plus the first broker reconcile (30 s after it) plus margin.
_ENGINE_STARTUP_GRACE_SECONDS = 180


def _age_seconds(ts) -> Optional[float]:
    return (utcnow() - ts).total_seconds() if ts else None


async def _engine_heartbeat_age(session: AsyncSession) -> Optional[float]:
    ts = (await session.execute(text(
        "SELECT updated_at FROM process_heartbeats WHERE process_name = 'trading_engine'"
    ))).scalar()
    return _age_seconds(ts)


async def _resume_checks(session: AsyncSession) -> list[dict]:
    """What must be true before new entries are allowed again."""
    checks = []

    def add(key, ok, text_):
        checks.append({"key": key, "ok": ok, "text": text_})

    heartbeat_age = await _engine_heartbeat_age(session)
    if heartbeat_age is not None and heartbeat_age <= _ENGINE_STALE_SECONDS:
        add("engine", True, f"Trading engine running (heartbeat {heartbeat_age:.0f}s ago)")
    else:
        add("engine", False, "Trading engine isn't running. Start it first.")

    health = (await session.execute(text(
        "SELECT user_stream_connected, last_broker_reconcile_at, updated_at FROM engine_health WHERE id = 1"
    ))).mappings().fetchone()
    health_fresh = health is not None and (_age_seconds(health["updated_at"]) or 1e9) <= _ENGINE_STALE_SECONDS
    if not health_fresh:
        add("stream", False, "The engine hasn't reported its connection status yet.")
    elif health["user_stream_connected"] is None:
        add("stream", True, "Paper mode (no Binance fill stream needed)")
    elif health["user_stream_connected"]:
        add("stream", True, "Binance fill stream connected")
    else:
        add("stream", False, "Binance fill stream is disconnected.")

    reconcile_age = _age_seconds(health["last_broker_reconcile_at"]) if health else None
    if reconcile_age is not None and reconcile_age <= _RECONCILE_STALE_SECONDS:
        add("reconcile", True, f"Orders reconciled {reconcile_age:.0f}s ago")
    elif health and health["last_broker_reconcile_at"] is None:
        add("reconcile", False, "The trading engine has just started and hasn't checked orders with Binance yet. "
                                "Try again in a minute.")
    else:
        add("reconcile", False, "Orders haven't been reconciled with Binance in the last 2 minutes.")

    running = [e for e in await emergency_events.open_events(session) if e["action"] != emergency_events.RESUME]
    if running:
        add("running", False, "An emergency action is still running. Wait for it to finish.")

    peak_state = await peak_drawdown.read_state(session)
    if peak_state["breached"]:
        add("peak_drawdown", False, f"Equity hit the {peak_state['limit'] * 100:g}% drawdown-from-peak "
                                    f"limit. Reset it on the Risk tab first.")

    baseline = (await session.execute(text(
        "SELECT starting_equity FROM daily_equity_snapshots WHERE trading_day = :day"
    ), {"day": trading_day()})).scalar()
    if baseline:
        limit = (await session.execute(text(
            "SELECT value FROM system_settings WHERE key = 'max_daily_drawdown_pct'"
        ))).scalar()
        limit = float(limit) if limit is not None else settings.MAX_DAILY_DRAWDOWN_PCT
        try:
            cfg = get_current_settings()
            equity = await TradingRepository(session).get_risk_equity(
                _rest_client if cfg.TRADING_MODE == "live" else None, cfg.INITIAL_PAPER_BALANCE, use_live_prices=True,
            )
            loss_pct = (baseline - equity) / baseline
            if loss_pct >= limit:
                add("loss", False, f"Today's loss {loss_pct * 100:.1f}% is over your {limit * 100:.0f}% limit. Resumes tomorrow.")
            else:
                add("loss", True, f"Today's loss {max(loss_pct, 0) * 100:.1f}% is within your {limit * 100:.0f}% limit")
        except Exception as e:
            logger.error(f"Resume check couldn't read equity: {e}")
            add("loss", False, "Couldn't read your account equity to check today's loss.")
    return checks


def _event_view(event: Optional[dict]) -> Optional[dict]:
    if event is None:
        return None
    confirm = None
    if event["acknowledged_at"] and event["created_at"]:
        confirm = round((event["acknowledged_at"] - event["created_at"]).total_seconds(), 1)
    return {
        "id": event["id"], "action": event["action"], "source": event["source"], "status": event["status"],
        "created_at": _iso(event["created_at"]), "acknowledged_at": _iso(event["acknowledged_at"]),
        "completed_at": _iso(event["completed_at"]), "confirm_seconds": confirm,
        "steps": event["steps"] or [], "error": event["error"],
    }


@app.get("/api/emergency/status")
async def emergency_status(checks: bool = False, session: AsyncSession = Depends(get_db_session)):
    """The halted banner and the Resume dialog (checks=true adds the resume checks)."""
    heartbeat_age = await _engine_heartbeat_age(session)
    open_positions = (await session.execute(text("SELECT COUNT(*) FROM positions WHERE status = 'OPEN'"))).scalar()
    return {
        "active": await emergency_events.kill_switch_flag(session),
        "engine_online": heartbeat_age is not None and heartbeat_age <= _ENGINE_STALE_SECONDS,
        "open_positions": open_positions,
        "latest": _event_view(await emergency_events.latest_event(session)),
        "checks": await _resume_checks(session) if checks else None,
    }


async def _rebase_after_balance_reset(since) -> Optional[float]:
    """Today's loss baseline set to the current equity if the balance itself
    was reset after `since` and the ledger is empty (see
    rebase_after_balance_reset); None when it was left alone."""
    try:
        return await rebase_after_balance_reset(since)
    except Exception as e:
        logger.error(f"Could not re-base the daily baseline after a balance reset: {e}")
        return None


@app.post("/api/emergency-reset")
async def reset_emergency_stop(
    session: AsyncSession = Depends(get_db_session),
    _local:  None        = Depends(verify_local_access),
    _key:    None        = Depends(verify_api_key),
):
    """Allows new entries again -- only when every resume check passes. Bots stay Stopped."""
    logger.warning("Resume trading requested via API.")
    # The balance may have been reset on Binance after a Reset Account wipe:
    # if so (and only then), today's loss is measured from the new balance --
    # before the loss check, which would otherwise compare it with the old one.
    await _rebase_after_balance_reset(await ledger_start())
    checks = await _resume_checks(session)
    if not all(c["ok"] for c in checks):
        raise HTTPException(status_code=409, detail={
            "message": "Trading can't resume yet.", "checks": checks,
        })
    try:
        event_id = await emergency_events.request_action(session, emergency_events.RESUME, "dashboard")
    except Exception as e:
        await session.rollback()
        logger.error(f"Couldn't record the resume request: {e}")
        raise HTTPException(status_code=503, detail="Couldn't save the change: the database didn't respond. Try again.")
    return {
        "status":   "trading_resumed",
        "event_id": event_id,
        "message":  "New entries are allowed. Start bots from Bot Center.",
    }

# Module invocation (python -m apps.worker.<name>) matches how api_server
# itself is already launched (python -m uvicorn apps.api.api_server:app)
# -- works without __init__.py files via PEP 420 implicit namespace
# packages, same as that existing launch command already relies on.
_RESTARTABLE_PROCESSES = {
    "trading_engine": [sys.executable, "-m", "apps.worker.trading_engine"],
    "monitor_loop":   [sys.executable, "-m", "apps.worker.monitor_loop"],
    "api_server":     [sys.executable, "-m", "uvicorn", "apps.api.api_server:app", "--host", "0.0.0.0", "--port", "8000"],
}

# ---------------------------------------------------------------------------
# Anomaly scanner (monitoring/anomaly_scanner.py). Scheduled scans run in
# monitor_loop.py; these endpoints serve the dashboard's Anomaly Scanner page
# and its on-demand Scan button.
# ---------------------------------------------------------------------------
class AnomalySettingsPayload(BaseModel):
    interval_minutes: float = Field(ge=anomaly_scanner.MIN_INTERVAL_MINUTES, le=anomaly_scanner.MAX_INTERVAL_MINUTES)
    enabled: bool = True


def _iso(ts):
    return ts.isoformat() + "Z" if ts else None


def _scan_row(r) -> dict:
    return {
        "id": r["id"], "trigger": r["trigger"], "status": r["status"],
        "started_at": _iso(r["started_at"]), "finished_at": _iso(r["finished_at"]),
        "duration_ms": r["duration_ms"], "checks_run": r["checks_run"], "checks_failed": r["checks_failed"],
        "findings": r["findings"], "critical": r["critical"], "warning": r["warning"], "info": r["info"],
        "new_findings": r["new_findings"], "resolved": r["resolved"], "error": r["error"],
    }


@app.get("/api/anomalies/status")
async def get_anomaly_status(session: AsyncSession = Depends(get_db_session)):
    cfg = await anomaly_scanner.get_settings(session)
    last = (await session.execute(text(
        "SELECT * FROM anomaly_scans ORDER BY started_at DESC LIMIT 1"
    ))).mappings().fetchone()
    last_done = (await session.execute(text(
        "SELECT * FROM anomaly_scans WHERE status <> 'running' ORDER BY started_at DESC LIMIT 1"
    ))).mappings().fetchone()
    running = bool(last and last["status"] == "running" and utcnow() - last["started_at"] < anomaly_scanner.RUNNING_TIMEOUT)
    counts = {f"{status}:{severity}": n for status, severity, n in (await session.execute(text(
        "SELECT status, severity, COUNT(*) FROM anomalies WHERE status IN ('open', 'acknowledged') GROUP BY status, severity"
    ))).fetchall()}
    open_counts = {s: counts.get(f"open:{s}", 0) for s in ("critical", "warning", "info")}
    by_category = dict((await session.execute(text(
        "SELECT category, COUNT(*) FROM anomalies WHERE status = 'open' GROUP BY category"
    ))).fetchall())
    next_at = None
    if cfg["enabled"]:
        next_at = (last["started_at"] + timedelta(minutes=cfg["interval_minutes"])) if last else utcnow()
    return {
        "settings": cfg,
        "running": running,
        "last_scan": _scan_row(last_done) if last_done else None,
        "next_scan_at": _iso(next_at),
        "open": {**open_counts, "total": sum(open_counts.values())},
        "acknowledged": sum(n for k, n in counts.items() if k.startswith("acknowledged:")),
        "by_category": by_category,
        "check_count": anomaly_scanner.CHECK_COUNT,
        "server_time": _iso(utcnow()),
    }


@app.get("/api/anomalies")
async def list_anomalies(session: AsyncSession = Depends(get_db_session), status: str = "open", limit: int = 300):
    status = status.lower()
    where = "" if status == "all" else "WHERE status = :status"
    rows = (await session.execute(text(f"""
        SELECT * FROM anomalies {where}
        ORDER BY CASE status WHEN 'open' THEN 0 WHEN 'acknowledged' THEN 1 ELSE 2 END,
                 CASE severity WHEN 'critical' THEN 0 WHEN 'warning' THEN 1 ELSE 2 END,
                 last_seen_at DESC
        LIMIT :limit
    """), {"status": status, "limit": min(max(limit, 1), 1000)})).mappings().fetchall()
    return [{
        "id": r["id"], "check_key": r["check_key"], "category": r["category"], "severity": r["severity"],
        "component": r["component"], "title": r["title"], "detail": r["detail"],
        "recommendation": r["recommendation"], "data": r["data"] or {}, "status": r["status"],
        "first_seen_at": _iso(r["first_seen_at"]), "last_seen_at": _iso(r["last_seen_at"]),
        "resolved_at": _iso(r["resolved_at"]), "acknowledged_at": _iso(r["acknowledged_at"]),
        "occurrences": r["occurrences"],
    } for r in rows]


@app.get("/api/anomalies/scans")
async def list_anomaly_scans(session: AsyncSession = Depends(get_db_session), limit: int = 25):
    rows = (await session.execute(text(
        "SELECT * FROM anomaly_scans ORDER BY started_at DESC LIMIT :limit"
    ), {"limit": min(max(limit, 1), anomaly_scanner.KEEP_SCANS)})).mappings().fetchall()
    return [_scan_row(r) for r in rows]


@app.post("/api/anomalies/scan", dependencies=[Depends(verify_api_key)])
async def run_anomaly_scan(cfg: Settings = Depends(get_current_settings)):
    result = await anomaly_scanner.run_scan("manual", _rest_client if cfg.TRADING_MODE == "live" else None)
    if result is None:
        raise HTTPException(status_code=409, detail="A scan is already running.")
    return result


@app.post("/api/anomalies/settings", dependencies=[Depends(verify_api_key)])
async def save_anomaly_settings(payload: AnomalySettingsPayload, session: AsyncSession = Depends(get_db_session)):
    return await anomaly_scanner.save_settings(session, payload.interval_minutes, payload.enabled)


@app.post("/api/anomalies/{anomaly_id}/{action}", dependencies=[Depends(verify_api_key)])
async def update_anomaly_status(anomaly_id: int, action: str, session: AsyncSession = Depends(get_db_session)):
    if action == "acknowledge":
        sql = "UPDATE anomalies SET status = 'acknowledged', acknowledged_at = :now WHERE id = :id AND status = 'open'"
    elif action == "reopen":
        sql = "UPDATE anomalies SET status = 'open', acknowledged_at = NULL WHERE id = :id AND status = 'acknowledged'"
    else:
        raise HTTPException(status_code=400, detail="Action must be 'acknowledge' or 'reopen'.")
    result = await session.execute(text(sql), {"id": anomaly_id, "now": utcnow()})
    await session.commit()
    if not result.rowcount:
        raise HTTPException(status_code=404, detail="No matching anomaly in a state that allows this action.")
    return {"id": anomaly_id, "status": "acknowledged" if action == "acknowledge" else "open"}


@app.get("/api/system/engine-status")
async def get_engine_status(session: AsyncSession = Depends(get_db_session)):
    """
    Powers the Logs tab's engine-status readout -- whether trading_engine,
    monitor_loop, and this api_server are actually alive right now, not
    just whether the dashboard can reach the API (which only proves
    api_server is up; the other two can silently die -- e.g. crashing on
    startup, or an OS-level launch failure -- while api_server keeps
    answering requests fine).

    "Running" reuses claim_singleton's own STALE_AFTER_SECONDS window: a
    heartbeat older than that is exactly what singleton_lock.py itself
    would treat as claimable-by-a-new-instance, i.e. functionally dead.
    api_server has no periodic heartbeat_loop of its own (register_pid
    writes once at startup, see its docstring) -- it's hardcoded running
    here since this endpoint only runs at all because api_server is up.
    """
    rows = (await session.execute(text(
        "SELECT process_name, pid, started_at, "
        "EXTRACT(EPOCH FROM (NOW() - updated_at)) AS heartbeat_age_seconds "
        "FROM process_heartbeats"
    ))).mappings().fetchall()
    by_name = {r["process_name"]: r for r in rows}

    engines = []
    for name in _RESTARTABLE_PROCESSES:
        row = by_name.get(name)
        if row is None:
            engines.append({
                "name": name, "running": False, "pid": None,
                "started_at": None, "heartbeat_age_seconds": None,
            })
        elif name == "api_server":
            engines.append({
                "name": name, "running": True, "pid": row["pid"],
                "started_at": row["started_at"].isoformat() + "Z", "heartbeat_age_seconds": None,
            })
        else:
            age = float(row["heartbeat_age_seconds"])
            engines.append({
                "name": name, "running": age < STALE_AFTER_SECONDS, "pid": row["pid"],
                "started_at": row["started_at"].isoformat() + "Z", "heartbeat_age_seconds": round(age, 1),
            })
    return {"engines": engines}

@app.post("/api/system/restart-all")
async def restart_all_processes(
    session: AsyncSession = Depends(get_db_session),
    _local:  None        = Depends(verify_local_access),
    _key:    None        = Depends(verify_api_key),
):
    """
    Kills and relaunches all 3 backend processes (trading_engine,
    monitor_loop, api_server) -- the click-button replacement for
    manually stopping and restarting all 3 in separate terminals. (New,
    deleted or edited bots no longer need this -- trading_engine reloads
    the `bots` table every 30 s, see TradingEngine._poll_bot_roster.)

    Each relaunch is delegated to scripts/restart_helper.py, spawned
    detached so it outlives this request (and, for api_server, outlives
    THIS process once its own helper kills it) -- an in-process
    "kill myself" can't relaunch itself afterward. api_server's own kill
    is delayed a couple seconds so this response has time to actually
    reach the browser first; the response promises a restart, not proof
    every process is back up yet.
    """
    logger.critical("Restart-all requested via API — restarting trading_engine, monitor_loop, and api_server.")
    if os.environ.get("NXS_DOCKER"):
        # PIDs and taskkill mean nothing across containers (and the
        # relaunch helper would start processes inside the API's).
        raise HTTPException(status_code=409, detail=(
            "The bot runs in Docker here: restart it on the server with "
            "`docker compose restart worker monitor api`."))
    rows = (await session.execute(text("SELECT process_name, pid, wrapper_pid FROM process_heartbeats"))).mappings().fetchall()
    pids = {r["process_name"]: (r["pid"], r["wrapper_pid"]) for r in rows}

    if os.environ.get("NXS_SUPERVISED"):
        # Run by scripts/supervisor.py: stop the processes and let it start
        # them again (relaunching here too would race it for the same locks
        # and port). The marker tells it these exits were asked for, so it
        # doesn't send "stopped" alerts for them.
        (PROJECT_ROOT / "logs").mkdir(exist_ok=True)
        (PROJECT_ROOT / "logs" / ".restart_requested").write_text(utcnow().isoformat())
        for name in ("trading_engine", "monitor_loop"):
            pid = pids.get(name, (None, None))[0]
            if pid:
                subprocess.run(["taskkill", "/F", "/PID", str(pid)], capture_output=True)
        asyncio.get_running_loop().call_later(2.0, os._exit, 0)   # after this response is sent
        return {
            "status":  "restarting",
            "message": "All 3 processes are restarting under the supervisor. The API will be briefly unreachable -- give it a few seconds.",
        }

    for name, relaunch_args in _RESTARTABLE_PROCESSES.items():
        delay_before_kill = 2.0 if name == "api_server" else 0.0
        old_pid, old_wrapper_pid = pids.get(name, (None, None))
        subprocess.Popen(
            [sys.executable, _RESTART_HELPER, str(delay_before_kill), name, str(old_pid or 0), str(old_wrapper_pid or 0), *relaunch_args],
            cwd=str(PROJECT_ROOT),
            creationflags=subprocess.DETACHED_PROCESS | subprocess.CREATE_NEW_PROCESS_GROUP,
            close_fds=True,
        )

    return {
        "status":  "restarting",
        "message": "All 3 processes are restarting in new console windows. The API will be briefly unreachable during its own restart — give it a few seconds before retrying.",
    }

# --- RESET ACCOUNT (dashboard's guided flow for a Binance testnet balance
# reset) --------------------------------------------------------------
# Binance's testnet/demo-trading balance reset is a website-only feature
# -- there's no REST endpoint for it (see settings.py's binance_rest_base
# docstring on the testnet -> demo-trading migration) -- so this can't be
# one click. The dashboard walks the user through: trigger emergency stop
# (existing /api/emergency-stop) -> go reset the balance on Binance's own
# site -> this status check confirms Binance is actually clear -> a typed
# "RESET" confirmation wipes local state to match. Same safety logic as
# scripts/reset_local_state_after_exchange_reset.py's CLI, just driven
# from the UI instead of a terminal prompt.
async def _exchange_clear_or_503():
    """check_exchange_clear, with a failed Binance read reported as such
    instead of a server error (or a guess)."""
    try:
        return await check_exchange_clear()
    except Exception as e:
        logger.error(f"Couldn't read Binance's positions/orders for Reset Account: {e}")
        raise HTTPException(status_code=503, detail="Couldn't read your positions and orders from Binance. Try again in a moment.")


@app.get("/api/system/reset-account/status")
async def reset_account_status(
    _local: None = Depends(verify_local_access),
    _key:   None = Depends(verify_api_key),
):
    active = await kill_switch_is_active()
    is_clear, open_positions, open_orders = await _exchange_clear_or_503()
    # The same reference point the wipe re-bases from (the last trade, or
    # else the last wipe), so "reset detected" here means the baseline moves.
    since = await ledger_start()
    balance = await exchange_balance_state(since)
    return {
        "wipe_refusal":       wipe_refusal(),
        "kill_switch_active": active,
        "exchange_clear":     is_clear,
        "open_positions":     open_positions,
        "open_orders":        open_orders,
        "last_local_activity": since.isoformat() + "Z" if since else None,
        **balance,
    }

@app.get("/api/system/reset-account/local-state-summary")
async def reset_account_local_state_summary(
    _local: None = Depends(verify_local_access),
    _key:   None = Depends(verify_api_key),
):
    return await get_table_counts()

class ResetAccountConfirmPayload(BaseModel):
    confirm: str

@app.post("/api/system/reset-account/wipe")
async def reset_account_wipe(
    payload: ResetAccountConfirmPayload,
    _local:  None = Depends(verify_local_access),
    _key:    None = Depends(verify_api_key),
):
    if payload.confirm.strip().upper() != "RESET":
        raise HTTPException(status_code=400, detail="Type RESET (case-insensitive) to confirm.")

    refusal = wipe_refusal()
    if refusal:
        raise HTTPException(status_code=409, detail=refusal)

    if not await kill_switch_is_active():
        raise HTTPException(
            status_code=409,
            detail="Emergency kill switch is not active. Trigger it first — this refuses to "
                   "wipe local state while new orders could still be placed.",
        )

    # Re-checked here, not trusted from an earlier status call -- time has
    # passed since the UI last checked, and this is the one guard standing
    # between "matches a real exchange reset" and "silently describes a
    # state that no longer exists."
    is_clear, open_positions, open_orders = await _exchange_clear_or_503()
    if not is_clear:
        raise HTTPException(
            status_code=409,
            detail=f"Binance still reports {open_positions} open position(s) and "
                   f"{open_orders} open order(s) — reset those on Binance before wiping local state.",
        )

    counts_before = await get_table_counts()
    since = await ledger_start()          # read before the history it comes from is cleared
    await archive_and_clear_ledger()
    logger.critical("Reset Account: local order/position/funding history archived and cleared via dashboard, matching an exchange reset.")
    # Today's loss is measured from the reset balance only if the balance
    # really was reset; clearing history alone never moves the baseline.
    baseline = await _rebase_after_balance_reset(since)
    baseline_note = (
        f"Today's loss limit now counts from the reset balance, ${baseline:,.2f}." if baseline is not None
        else "Today's loss limit still counts from today's starting balance: no balance reset was found on Binance."
    )
    return {
        "status":  "reset_complete",
        "cleared": counts_before,
        "baseline_rebased": baseline is not None,
        "message": f"Local trade history cleared (a copy is archived). {baseline_note} "
                   f"Kill switch is still ACTIVE — resume trading from the dashboard when ready.",
    }


if __name__ == "__main__":
    cfg = get_current_settings()
    uvicorn.run(
        "apps.api.api_server:app",
        host=cfg.API_HOST,
        port=cfg.API_PORT,
        reload=True,
        log_level=cfg.LOG_LEVEL.lower(),
    )
