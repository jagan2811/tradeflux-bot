from typing import Optional

import uvicorn
from fastapi import FastAPI, HTTPException, BackgroundTasks, WebSocket, WebSocketDisconnect, Depends
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession
from datetime import datetime, timedelta

from database.connection import AsyncSessionLocal
from database.repository import TradingRepository
from core.config.settings import Settings, settings
from core.logging import setup_logger
from risk.kill_switch import EmergencyKillSwitch
from execution.brokers.binance_rest import BinanceRestClient
from market_data.adapters.binance_symbol_validator import is_well_formed_symbol, symbol_exists_on_binance
from core.ws_manager import manager
from apps.api.dependencies import get_db_session, get_current_settings, verify_local_access, verify_api_key

logger = setup_logger("APIServer")

app = FastAPI(title="Quant Nexus API", version="2.6.0")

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

# --- GLOBAL CLIENTS ---
# Best-effort, redundant fast-path for emergency-stop cancels only (see
# trigger_emergency_stop below) — NOT the authoritative kill-switch path.
# The authoritative path is: set the DB flag here -> trading_engine's
# _poll_kill_switch_flag picks it up within 5s -> its own
# EmergencyKillSwitch (attached to the real OrderManager) cancels orders
# AND flattens positions correctly, because it's the process that
# actually owns the broker/position state.
_rest_client = BinanceRestClient()
_kill_switch = EmergencyKillSwitch(_rest_client)

# --- STATIC BOT METADATA (display-only; status/pnl/trades are computed
# fresh from the DB on every GET /api/bots — see get_active_bots) ---
BOT_METADATA = [
    {"id": 1,  "name": "EMA Trend BTC",   "pair": "BTCUSDT", "strategy": "EMA_CROSS_V1",   "iconStr": "₿", "badgeColor": "bg-orange-500"},
    {"id": 2,  "name": "Grid Trader ETH", "pair": "ETHUSDT", "strategy": "GRID_V1",        "iconStr": "Ξ", "badgeColor": "bg-blue-500"},
    {"id": 3,  "name": "Scalper Pro SOL", "pair": "SOLUSDT", "strategy": "SCALPER_PRO_V1", "iconStr": "◎", "badgeColor": "bg-purple-500"},
    {"id": 4,  "name": "Scalper Pro BTC", "pair": "BTCUSDT", "strategy": "SCALPER_PRO_V1", "iconStr": "⚡", "badgeColor": "bg-red-500"},
    # Top-20-by-market-cap expansion. Quote asset is USDC where Binance
    # lists a USDC-margined perpetual for the coin (puts the previously
    # idle USDC balance to work), else USDT.
    {"id": 5,  "name": "EMA Trend BNB",   "pair": "BNBUSDC",  "strategy": "EMA_CROSS_V1",   "iconStr": "B", "badgeColor": "bg-yellow-500"},
    {"id": 6,  "name": "EMA Trend LINK",  "pair": "LINKUSDC", "strategy": "EMA_CROSS_V1",   "iconStr": "L", "badgeColor": "bg-blue-600"},
    {"id": 7,  "name": "EMA Trend ADA",   "pair": "ADAUSDC",  "strategy": "EMA_CROSS_V1",   "iconStr": "A", "badgeColor": "bg-indigo-500"},
    {"id": 8,  "name": "EMA Trend LTC",   "pair": "LTCUSDC",  "strategy": "EMA_CROSS_V1",   "iconStr": "Ł", "badgeColor": "bg-slate-400"},
    {"id": 9,  "name": "Grid Trader XRP", "pair": "XRPUSDC",  "strategy": "GRID_V1",        "iconStr": "X", "badgeColor": "bg-slate-700"},
    {"id": 10, "name": "Grid Trader XLM", "pair": "XLMUSDT",  "strategy": "GRID_V1",        "iconStr": "S", "badgeColor": "bg-sky-500"},
    {"id": 11, "name": "Grid Trader BCH", "pair": "BCHUSDC",  "strategy": "GRID_V1",        "iconStr": "B", "badgeColor": "bg-emerald-600"},
    {"id": 12, "name": "Grid Trader TRX", "pair": "TRXUSDT",  "strategy": "GRID_V1",        "iconStr": "T", "badgeColor": "bg-red-600"},
    {"id": 13, "name": "Scalper DOGE",    "pair": "DOGEUSDC", "strategy": "SCALPER_PRO_V1", "iconStr": "D", "badgeColor": "bg-amber-500"},
    {"id": 14, "name": "Scalper ZEC",     "pair": "ZECUSDC",  "strategy": "SCALPER_PRO_V1", "iconStr": "Z", "badgeColor": "bg-yellow-600"},
    {"id": 15, "name": "Scalper HYPE",    "pair": "HYPEUSDT", "strategy": "SCALPER_PRO_V1", "iconStr": "H", "badgeColor": "bg-teal-500"},
    {"id": 16, "name": "Scalper XMR",     "pair": "XMRUSDT",  "strategy": "SCALPER_PRO_V1", "iconStr": "M", "badgeColor": "bg-orange-700"},
    # Bollinger Bands mean-reversion -- given equal footing on the same
    # three symbols this bot started with (bots 1-3).
    {"id": 17, "name": "Bollinger BTC",   "pair": "BTCUSDT",  "strategy": "BOLLINGER_V1",   "iconStr": "β", "badgeColor": "bg-cyan-600"},
    {"id": 18, "name": "Bollinger ETH",   "pair": "ETHUSDT",  "strategy": "BOLLINGER_V1",   "iconStr": "β", "badgeColor": "bg-cyan-700"},
    {"id": 19, "name": "Bollinger SOL",   "pair": "SOLUSDT",  "strategy": "BOLLINGER_V1",   "iconStr": "β", "badgeColor": "bg-cyan-800"},
    # Top-50-by-market-cap expansion (bots 20-55). Same USDC-where-available,
    # else USDT convention as the top-20 batch above. Strategy rotates
    # EMA/Grid/Scalper round-robin across symbols in market-cap rank order;
    # stablecoins, wrapped/synthetic tokens, and exchange tokens with no
    # Binance Futures listing (e.g. CRO, MNT, OKB) are excluded.
    {"id": 20, "name": "EMA Trend UNI",    "pair": "UNIUSDC",      "strategy": "EMA_CROSS_V1",   "iconStr": "U", "badgeColor": "bg-fuchsia-500"},
    {"id": 21, "name": "Grid Trader AVAX", "pair": "AVAXUSDC",     "strategy": "GRID_V1",        "iconStr": "A", "badgeColor": "bg-lime-600"},
    {"id": 22, "name": "Scalper HBAR",     "pair": "HBARUSDC",     "strategy": "SCALPER_PRO_V1", "iconStr": "H", "badgeColor": "bg-rose-500"},
    {"id": 23, "name": "EMA Trend NEAR",   "pair": "NEARUSDC",     "strategy": "EMA_CROSS_V1",   "iconStr": "N", "badgeColor": "bg-violet-600"},
    {"id": 24, "name": "Grid Trader SHIB", "pair": "1000SHIBUSDC", "strategy": "GRID_V1",        "iconStr": "S", "badgeColor": "bg-amber-600"},
    {"id": 25, "name": "Scalper SUI",      "pair": "SUIUSDC",      "strategy": "SCALPER_PRO_V1", "iconStr": "S", "badgeColor": "bg-cyan-500"},
    {"id": 26, "name": "EMA Trend TAO",    "pair": "TAOUSDT",      "strategy": "EMA_CROSS_V1",   "iconStr": "T", "badgeColor": "bg-emerald-500"},
    {"id": 27, "name": "Grid Trader AAVE", "pair": "AAVEUSDC",     "strategy": "GRID_V1",        "iconStr": "A", "badgeColor": "bg-pink-600"},
    {"id": 28, "name": "Scalper ASTER",    "pair": "ASTERUSDT",    "strategy": "SCALPER_PRO_V1", "iconStr": "A", "badgeColor": "bg-indigo-600"},
    {"id": 29, "name": "EMA Trend DOT",    "pair": "DOTUSDT",      "strategy": "EMA_CROSS_V1",   "iconStr": "D", "badgeColor": "bg-orange-500"},
    {"id": 30, "name": "Grid Trader ONDO", "pair": "ONDOUSDT",     "strategy": "GRID_V1",        "iconStr": "O", "badgeColor": "bg-teal-600"},
    {"id": 31, "name": "Scalper MORPHO",   "pair": "MORPHOUSDT",   "strategy": "SCALPER_PRO_V1", "iconStr": "M", "badgeColor": "bg-sky-600"},
    {"id": 32, "name": "EMA Trend ICP",    "pair": "ICPUSDT",      "strategy": "EMA_CROSS_V1",   "iconStr": "I", "badgeColor": "bg-fuchsia-600"},
    {"id": 33, "name": "Grid Trader WLD",  "pair": "WLDUSDC",      "strategy": "GRID_V1",        "iconStr": "W", "badgeColor": "bg-lime-500"},
    {"id": 34, "name": "Scalper ENA",      "pair": "ENAUSDC",      "strategy": "SCALPER_PRO_V1", "iconStr": "E", "badgeColor": "bg-rose-600"},
    {"id": 35, "name": "EMA Trend PEPE",   "pair": "1000PEPEUSDC", "strategy": "EMA_CROSS_V1",   "iconStr": "P", "badgeColor": "bg-violet-500"},
    {"id": 36, "name": "Grid Trader SKY",  "pair": "SKYUSDT",      "strategy": "GRID_V1",        "iconStr": "S", "badgeColor": "bg-amber-500"},
    {"id": 37, "name": "Scalper ETC",      "pair": "ETCUSDT",      "strategy": "SCALPER_PRO_V1", "iconStr": "E", "badgeColor": "bg-cyan-600"},
    {"id": 38, "name": "EMA Trend POL",    "pair": "POLUSDT",      "strategy": "EMA_CROSS_V1",   "iconStr": "P", "badgeColor": "bg-emerald-600"},
    {"id": 39, "name": "Grid Trader KAS",  "pair": "KASUSDT",      "strategy": "GRID_V1",        "iconStr": "K", "badgeColor": "bg-pink-500"},
    {"id": 40, "name": "Scalper ARB",      "pair": "ARBUSDC",      "strategy": "SCALPER_PRO_V1", "iconStr": "A", "badgeColor": "bg-indigo-500"},
    {"id": 41, "name": "EMA Trend QNT",    "pair": "QNTUSDT",      "strategy": "EMA_CROSS_V1",   "iconStr": "Q", "badgeColor": "bg-orange-600"},
    {"id": 42, "name": "Grid Trader ATOM", "pair": "ATOMUSDT",     "strategy": "GRID_V1",        "iconStr": "A", "badgeColor": "bg-teal-500"},
    {"id": 43, "name": "Scalper ALGO",     "pair": "ALGOUSDT",     "strategy": "SCALPER_PRO_V1", "iconStr": "A", "badgeColor": "bg-sky-500"},
    {"id": 44, "name": "EMA Trend JUP",    "pair": "JUPUSDT",      "strategy": "EMA_CROSS_V1",   "iconStr": "J", "badgeColor": "bg-fuchsia-500"},
    {"id": 45, "name": "Grid Trader DASH", "pair": "DASHUSDT",     "strategy": "GRID_V1",        "iconStr": "D", "badgeColor": "bg-lime-600"},
    {"id": 46, "name": "Scalper RENDER",   "pair": "RENDERUSDT",   "strategy": "SCALPER_PRO_V1", "iconStr": "R", "badgeColor": "bg-rose-500"},
    {"id": 47, "name": "EMA Trend CAKE",   "pair": "CAKEUSDT",     "strategy": "EMA_CROSS_V1",   "iconStr": "C", "badgeColor": "bg-violet-600"},
    {"id": 48, "name": "Grid Trader FIL",  "pair": "FILUSDC",      "strategy": "GRID_V1",        "iconStr": "F", "badgeColor": "bg-amber-600"},
    {"id": 49, "name": "Scalper VET",      "pair": "VETUSDT",      "strategy": "SCALPER_PRO_V1", "iconStr": "V", "badgeColor": "bg-cyan-500"},
    {"id": 50, "name": "EMA Trend INJ",    "pair": "INJUSDT",      "strategy": "EMA_CROSS_V1",   "iconStr": "I", "badgeColor": "bg-emerald-500"},
    {"id": 51, "name": "Grid Trader APT",  "pair": "APTUSDT",      "strategy": "GRID_V1",        "iconStr": "A", "badgeColor": "bg-pink-600"},
    {"id": 52, "name": "Scalper CRV",      "pair": "CRVUSDC",      "strategy": "SCALPER_PRO_V1", "iconStr": "C", "badgeColor": "bg-indigo-600"},
    {"id": 53, "name": "EMA Trend STX",    "pair": "STXUSDT",      "strategy": "EMA_CROSS_V1",   "iconStr": "S", "badgeColor": "bg-orange-500"},
    {"id": 54, "name": "Grid Trader PYTH", "pair": "PYTHUSDT",     "strategy": "GRID_V1",        "iconStr": "P", "badgeColor": "bg-teal-600"},
    {"id": 55, "name": "Scalper FET",      "pair": "FETUSDT",      "strategy": "SCALPER_PRO_V1", "iconStr": "F", "badgeColor": "bg-sky-600"},
]

# --- PYDANTIC MODELS ---
class BotSettingsPayload(BaseModel):
    investment_amount: float
    grid_lower: float
    grid_upper: float
    grids: int
    stop_loss_pct: float
    take_profit_pct: float
    auto_compound: bool
    leverage: float
    # None = no deadline (the default) -- a position can sit open until its
    # own SL/TP closes it. A value force-closes it at market once it's been
    # open this many minutes, regardless of whether either has triggered.
    max_hold_minutes: Optional[int] = None

RECENT_SIGNALS = []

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

class LogMessage(BaseModel):
    level: str
    message: str

class NotePayload(BaseModel):
    content: str = Field(min_length=1)

class WatchlistAddPayload(BaseModel):
    symbol: str

class ClosePositionRequest(BaseModel):
    # None (or an absent body) = immediate market close. A value = a
    # reduce-only LIMIT order resting at that price instead.
    limit_price: float | None = None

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
        "time":      datetime.utcnow().strftime("%H:%M:%S"),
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
    if len(RECENT_SIGNALS) > 30:
        RECENT_SIGNALS.pop()
    return {"status": "broadcasted"}

@app.get("/api/signals")
async def get_live_signals():
    return RECENT_SIGNALS

@app.post("/api/internal/log", dependencies=[Depends(verify_local_access)])
async def receive_internal_log(log: LogMessage):
    await log_manager.broadcast({
        "timestamp": datetime.utcnow().strftime("%H:%M:%S"),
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
    note = await repo.create_note(payload.content.strip())
    logger.info(f"Note created (id={note.id})")
    return _serialize_note(note)

@app.put("/api/notes/{note_id}", dependencies=[Depends(verify_api_key)])
async def update_note(note_id: int, payload: NotePayload, session: AsyncSession = Depends(get_db_session)):
    repo = TradingRepository(session)
    note = await repo.update_note(note_id, payload.content.strip())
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

# --- LIFECYCLE ---
@app.on_event("startup")
async def startup_event():
    # startup_event is an event hook — Depends() cannot be used here,
    # so we open the session manually just for this initialisation step.
    cfg: Settings = get_current_settings()
    logger.info(f"Starting API Server on {cfg.API_HOST}:{cfg.API_PORT} | Mode: {cfg.TRADING_MODE}")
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
                INSERT INTO system_settings (key, value)
                VALUES ('min_signal_confidence', :val)
                ON CONFLICT (key) DO NOTHING
            """), {"val": cfg.MIN_SIGNAL_CONFIDENCE})
            for bot in BOT_METADATA:
                await session.execute(text("""
                    INSERT INTO bot_status (bot_id, status, updated_at)
                    VALUES (:bot_id, 'Running', NOW())
                    ON CONFLICT (bot_id) DO NOTHING
                """), {"bot_id": bot["id"]})
            await session.commit()
        except Exception as e:
            logger.warning(f"Could not initialise system_flags/system_settings/bot_status rows: {e}")

# --- EXTERNAL API ROUTES (used by the React dashboard) ---
@app.get("/api/health")
async def health_check(
    session: AsyncSession = Depends(get_db_session),
    cfg:     Settings     = Depends(get_current_settings),
):
    db_flag = _kill_switch.is_active
    position_mismatch = False
    try:
        result = await session.execute(
            text("SELECT key, value FROM system_flags WHERE key IN ('kill_switch_active', 'position_mismatch_detected')")
        )
        flags = {row[0]: bool(row[1]) for row in result.fetchall()}
        db_flag = flags.get("kill_switch_active", db_flag)
        position_mismatch = flags.get("position_mismatch_detected", False)
    except Exception:
        pass

    return {
        "status":                   "ok",
        "kill_switch_active":       db_flag,
        "position_mismatch_active": position_mismatch,
        "version":                  app.version,
        "trading_mode":             cfg.TRADING_MODE,
        "environment":              "testnet" if cfg.BINANCE_TESTNET else "production",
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

    bots = []
    for meta in BOT_METADATA:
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

# Human-readable description of what each real strategy actually does —
# shown under its name on the Strategies tab. Not marketing copy: matches
# the docstring of the corresponding class in strategies/.
_STRATEGY_DESCRIPTIONS = {
    "EMA_CROSS_V1":   "Trend Following (EMA Crossover)",
    "GRID_V1":        "Grid-Bounded Mean Reversion",
    "SCALPER_PRO_V1": "Micro Scalping (RSI + ATR)",
    "BOLLINGER_V1":   "Band Mean Reversion (Bollinger)",
}

@app.get("/api/strategies/summary")
async def get_strategies_summary(session: AsyncSession = Depends(get_db_session)):
    """
    Real per-strategy-type rollup for the Strategies tab, aggregating
    across every bot running that strategy. Previously this tab was two
    fully static cards -- one of which ("MEAN_REV_V2") isn't a strategy
    that exists anywhere in this codebase at all.
    """
    status_rows = await session.execute(text("SELECT bot_id, status FROM bot_status"))
    status_by_bot = {row.bot_id: row.status for row in status_rows}

    bots_by_strategy = {}
    for meta in BOT_METADATA:
        bots_by_strategy.setdefault(meta["strategy"], []).append(meta)

    strategies = []
    for strategy_id, bots in bots_by_strategy.items():
        bot_ids = [b["id"] for b in bots]
        running_count = sum(1 for bid in bot_ids if status_by_bot.get(bid, "Running") == "Running")

        perf = (await session.execute(text("""
            SELECT
                COUNT(*) FILTER (WHERE status = 'CLOSED') AS closed_trades,
                COUNT(*) FILTER (WHERE status = 'CLOSED' AND realized_pnl > 0) AS wins
            FROM positions
            WHERE bot_id = ANY(:bot_ids)
        """), {"bot_ids": bot_ids})).mappings().fetchone()
        closed_trades = int(perf["closed_trades"] or 0)
        wins = int(perf["wins"] or 0)
        win_rate_pct = round((wins / closed_trades * 100), 1) if closed_trades else None

        strategies.append({
            "strategy_id":    strategy_id,
            "description":    _STRATEGY_DESCRIPTIONS.get(strategy_id, strategy_id),
            "bot_count":      len(bot_ids),
            "running_count":  running_count,
            "status":         "Running" if running_count > 0 else "Paused",
            "symbols":        [b["pair"] for b in bots],
            "closed_trades":  closed_trades,
            "win_rate_pct":   win_rate_pct,
        })
    return strategies

@app.get("/api/bots/summary")
async def get_bots_summary(session: AsyncSession = Depends(get_db_session)):
    """
    Real numbers for the Bot Center header cards. These were previously
    hardcoded literals claiming 12 total bots (this system runs exactly
    4, from BOT_METADATA), a fixed 24h profit, a fixed win rate, and a
    fixed active-trades/volume figure that never changed regardless of
    what the bots actually did.
    """
    status_rows = await session.execute(text("SELECT bot_id, status FROM bot_status"))
    status_by_bot = {row.bot_id: row.status for row in status_rows}

    active_count = paused_count = stopped_count = 0
    for meta in BOT_METADATA:
        status = status_by_bot.get(meta["id"], "Running")
        if status == "Running":
            active_count += 1
        elif status == "Paused":
            paused_count += 1
        else:
            stopped_count += 1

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
        best_bot_name = next((m["name"] for m in BOT_METADATA if m["id"] == best_bot_id), None)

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
        "total_bots":        len(BOT_METADATA),
        "active_count":      active_count,
        "paused_count":      paused_count,
        "stopped_count":     stopped_count,
        "profit_24h_total":  round(total_profit_24h, 2),
        "best_bot_name":     best_bot_name,
        "best_bot_pnl_24h":  round(best_bot_pnl_24h, 2),
        "win_rate_pct":      round(win_rate_pct, 1),
        "active_trades":     active_trades,
        "total_volume":      round(total_volume, 2),
    }

@app.post("/api/bots/{bot_id}/action", dependencies=[Depends(verify_api_key)])
async def manage_bot(
    bot_id:  int,
    request: BotActionRequest,
    session: AsyncSession = Depends(get_db_session),
):
    valid_actions = ["start", "pause", "stop"]
    if request.action not in valid_actions:
        raise HTTPException(status_code=400, detail=f"Invalid action. Must be one of {valid_actions}")
    if _kill_switch.is_active and request.action == "start":
        raise HTTPException(status_code=403, detail="Cannot start bot while Emergency Kill Switch is active.")
    if not any(b["id"] == bot_id for b in BOT_METADATA):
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
        "auto_compound":     True,
        "leverage":          5.0,
        "max_hold_minutes":  None,
    }

    try:
        result = await session.execute(
            text("SELECT * FROM bot_configs WHERE bot_id = :bot_id"),
            {"bot_id": bot_id},
        )
        row = result.mappings().fetchone()
        if row:
            return dict(row)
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
             stop_loss_pct, take_profit_pct, auto_compound, leverage, max_hold_minutes)
        VALUES (:id, :inv, :gl, :gu, :g, :sl, :tp, :ac, :lev, :mhm)
        ON CONFLICT (bot_id) DO UPDATE SET
            investment_amount = EXCLUDED.investment_amount,
            grid_lower        = EXCLUDED.grid_lower,
            grid_upper        = EXCLUDED.grid_upper,
            grids             = EXCLUDED.grids,
            stop_loss_pct     = EXCLUDED.stop_loss_pct,
            take_profit_pct   = EXCLUDED.take_profit_pct,
            auto_compound     = EXCLUDED.auto_compound,
            leverage          = EXCLUDED.leverage,
            max_hold_minutes  = EXCLUDED.max_hold_minutes
    """), {
        "id": bot_id, "inv": payload.investment_amount,
        "gl": payload.grid_lower,  "gu": payload.grid_upper,
        "g":  payload.grids,       "sl": payload.stop_loss_pct,
        "tp": payload.take_profit_pct, "ac": payload.auto_compound,
        "lev": payload.leverage, "mhm": payload.max_hold_minutes,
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
        bot_symbol = next((b["pair"] for b in BOT_METADATA if b["id"] == bot_id), None)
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
        today = datetime.utcnow().date()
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
    (shared with the drawdown kill switch) for "right now", and closed
    positions' realized_pnl grouped by day (same query as
    /api/portfolio/performance) for "as of N days ago".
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

    daily_rows = (await session.execute(text("""
        SELECT DATE(closed_at) as date, SUM(realized_pnl) as daily_pnl
        FROM positions
        WHERE status = 'CLOSED' AND closed_at IS NOT NULL
        GROUP BY DATE(closed_at)
        ORDER BY date ASC
    """))).mappings().fetchall()

    curve = {}
    running = initial_balance
    for row in daily_rows:
        running += float(row["daily_pnl"])
        curve[row["date"]] = running

    def equity_asof(target_date) -> float:
        """Latest known cumulative equity on or before target_date; falls back
        to the starting balance if trading hadn't begun yet by that date."""
        applicable = [v for d, v in curve.items() if d <= target_date]
        return applicable[-1] if applicable else initial_balance

    today = datetime.utcnow().date()
    equity_yesterday = equity_asof(today - timedelta(days=1))
    equity_7d_ago = equity_asof(today - timedelta(days=7))
    equity_30d_ago = equity_asof(today - timedelta(days=30))
    equity_month_start = equity_asof(today.replace(day=1) - timedelta(days=1))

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
        limit = 200 if bot_id is not None else 20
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
        params = {"limit": limit}
        if bot_id is not None:
            query += " WHERE p.bot_id = :bot_id"
            params["bot_id"] = bot_id
        query += " ORDER BY p.opened_at DESC LIMIT :limit"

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
                # Sent as UTC ISO-8601 (created_at is stored via datetime.utcnow())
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

@app.post("/api/emergency-stop")
async def trigger_emergency_stop(
    background_tasks: BackgroundTasks,
    session: AsyncSession = Depends(get_db_session),
    _local:  None        = Depends(verify_local_access),
    _key:    None        = Depends(verify_api_key),
):
    logger.critical("Emergency stop requested via API!")
    active_symbols = [b["pair"] for b in BOT_METADATA]

    # Redundant best-effort fast path (see _kill_switch comment above) —
    # NOT what actually flattens positions. Deliberately does NOT touch
    # order_executions directly: the old code optimistically marked every
    # open order CANCELED in the DB regardless of whether the broker call
    # actually succeeded, which could leave the DB claiming "canceled"
    # for an order still live at the exchange. The DB is only ever
    # updated by OrderManager, from a confirmed broker response.
    background_tasks.add_task(_kill_switch.trigger_emergency_stop, active_symbols)

    try:
        await _set_kill_switch_flag(session, active=True)
        # The kill switch alone only blocks new orders and flattens what's
        # already open -- it doesn't touch a bot's own Running/Paused/
        # Stopped state, so the Bot Center kept showing every bot as
        # "Running" right after an emergency stop even though nothing
        # could actually trade. Stop every bot too, so the dashboard
        # reflects reality and nothing quietly resumes generating signals
        # the moment the kill switch is later reset. Left Stopped (not
        # auto-restarted) on emergency-reset -- resuming trading after an
        # incident should be a deliberate per-bot choice, not automatic.
        await session.execute(text("""
            INSERT INTO bot_status (bot_id, status, updated_at)
            SELECT unnest(CAST(:bot_ids AS int[])), 'Stopped', NOW()
            ON CONFLICT (bot_id) DO UPDATE
                SET status     = 'Stopped',
                    updated_at = EXCLUDED.updated_at
        """), {"bot_ids": [b["id"] for b in BOT_METADATA]})
        await session.commit()
        logger.info("Kill switch flag set in DB and every bot marked Stopped. Trading engine will cancel orders and flatten positions within 5 seconds.")
    except Exception as e:
        logger.error(f"Failed to write kill switch flag / stop bots in DB: {e}")

    return {
        "status":           "emergency_stop_activated",
        "message":          "Kill switch written to DB and every bot marked Stopped. Trading engine will halt, cancel open orders, and flatten open positions within 5 seconds.",
        "affected_symbols": active_symbols,
    }

@app.post("/api/emergency-reset")
async def reset_emergency_stop(
    session: AsyncSession = Depends(get_db_session),
    _local:  None        = Depends(verify_local_access),
    _key:    None        = Depends(verify_api_key),
):
    """Deactivates the kill switch. The engine picks up the DB change within 5 seconds."""
    logger.warning("Emergency stop RESET requested via API.")
    _kill_switch.reset()

    try:
        await _set_kill_switch_flag(session, active=False)
        await session.commit()
        logger.info("Kill switch flag cleared in DB. Trading engine may resume.")
    except Exception as e:
        logger.error(f"Failed to reset kill switch flag: {e}")

    return {
        "status":  "kill_switch_reset",
        "message": "Trading engine will resume normal operation within 5 seconds.",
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
