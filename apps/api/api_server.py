import uvicorn
from fastapi import FastAPI, HTTPException, BackgroundTasks, WebSocket, WebSocketDisconnect, Depends
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession
from datetime import datetime, timedelta

from database.connection import AsyncSessionLocal
from core.config.settings import Settings, settings
from core.logging import setup_logger
from risk.kill_switch import EmergencyKillSwitch
from execution.brokers.binance_rest import BinanceRestClient
from core.ws_manager import manager
from apps.api.dependencies import get_db_session, get_current_settings, verify_local_access

logger = setup_logger("APIServer")

app = FastAPI(title="Quant Nexus API", version="2.5.0")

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
    allow_methods=["GET", "POST", "DELETE", "OPTIONS"],
    allow_headers=["Content-Type", "Authorization", "X-Requested-With"],
)

# --- GLOBAL CLIENTS ---
rest_client = BinanceRestClient()
kill_switch = EmergencyKillSwitch(rest_client)

# --- IN-MEMORY BOT STATE ---
ACTIVE_BOTS = [
    {"id": 1, "name": "EMA Trend BTC",  "pair": "BTCUSDT", "strategy": "EMA_CROSS_V1",   "status": "Running", "pnl": "+$0.00", "winRate": "0.0%", "trades": 0, "perf": 0, "pnlColor": "text-slate-500", "barColor": "bg-emerald-500", "badgeColor": "bg-orange-500", "iconStr": "₿"},
    {"id": 2, "name": "EMA Trend ETH",  "pair": "ETHUSDT", "strategy": "EMA_CROSS_V1",   "status": "Running", "pnl": "+$0.00", "winRate": "0.0%", "trades": 0, "perf": 0, "pnlColor": "text-slate-500", "barColor": "bg-emerald-500", "badgeColor": "bg-blue-500",   "iconStr": "Ξ"},
    {"id": 3, "name": "EMA Trend SOL",  "pair": "SOLUSDT", "strategy": "EMA_CROSS_V1",   "status": "Running", "pnl": "+$0.00", "winRate": "0.0%", "trades": 0, "perf": 0, "pnlColor": "text-slate-500", "barColor": "bg-emerald-500", "badgeColor": "bg-purple-500", "iconStr": "◎"},
    {"id": 4, "name": "Scalper Pro BTC","pair": "BTCUSDT", "strategy": "SCALPER_PRO_V1", "status": "Running", "pnl": "+$0.00", "winRate": "0.0%", "trades": 0, "perf": 0, "pnlColor": "text-slate-500", "barColor": "bg-emerald-500", "badgeColor": "bg-red-500",    "iconStr": "⚡"},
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

RECENT_SIGNALS = []

class SignalPayload(BaseModel):
    symbol: str
    side: str
    strategy: str
    price: float
    confidence: float

class BotActionRequest(BaseModel):
    action: str

class LogMessage(BaseModel):
    level: str
    message: str

# --- WEBSOCKET MANAGER ---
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

# --- INTERNAL ROUTES (used by the trading engine worker) ---
@app.post("/api/internal/tick")
async def receive_internal_tick(data: dict):
    await manager.broadcast({"type": "TICK", "data": data})
    return {"status": "broadcasted"}

@app.post("/api/internal/signal")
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
        "entry":     f"${payload.price:,.2f}",
        "tp":        f"${payload.price * tp_mult:,.2f}",
        "sl":        f"${payload.price * sl_mult:,.2f}",
        "conf":      int(payload.confidence * 100),
        "strategy":  payload.strategy,
    }
    RECENT_SIGNALS.insert(0, signal_data)
    if len(RECENT_SIGNALS) > 30:
        RECENT_SIGNALS.pop()
    return {"status": "broadcasted"}

@app.get("/api/signals")
async def get_live_signals():
    return RECENT_SIGNALS

@app.post("/api/internal/log")
async def receive_internal_log(log: LogMessage):
    await log_manager.broadcast({
        "timestamp": datetime.utcnow().strftime("%H:%M:%S"),
        "level":     log.level.upper(),
        "message":   log.message,
    })
    return {"status": "broadcasted"}

# --- LIFECYCLE ---
@app.on_event("startup")
async def startup_event():
    # startup_event is an event hook — Depends() cannot be used here,
    # so we open the session manually just for this initialisation step.
    cfg: Settings = get_current_settings()
    logger.info(f"Starting API Server on {cfg.API_HOST}:{cfg.API_PORT}")
    logger.info(f"Testnet Mode: {cfg.BINANCE_TESTNET}")

    async with AsyncSessionLocal() as session:
        try:
            await session.execute(text("""
                INSERT INTO system_flags (key, value)
                VALUES ('kill_switch_active', FALSE)
                ON CONFLICT (key) DO NOTHING
            """))
            await session.commit()
        except Exception as e:
            logger.warning(f"Could not initialise system_flags row: {e}")

# --- EXTERNAL API ROUTES (used by the React dashboard) ---
@app.get("/api/health")
async def health_check(
    session: AsyncSession = Depends(get_db_session),
    cfg:     Settings     = Depends(get_current_settings),
):
    db_flag = kill_switch.is_active
    try:
        result = await session.execute(
            text("SELECT value FROM system_flags WHERE key = 'kill_switch_active'")
        )
        row = result.fetchone()
        if row:
            db_flag = bool(row[0])
    except Exception:
        pass

    return {
        "status":            "ok",
        "kill_switch_active": db_flag,
        "version":           app.version,
        "environment":       "testnet" if cfg.BINANCE_TESTNET else "production",
    }

@app.get("/api/bots")
async def get_active_bots():
    return ACTIVE_BOTS

@app.post("/api/bots/{bot_id}/action")
async def manage_bot(
    bot_id:  int,
    request: BotActionRequest,
    session: AsyncSession = Depends(get_db_session),
):
    valid_actions = ["start", "pause", "stop"]
    if request.action not in valid_actions:
        raise HTTPException(status_code=400, detail=f"Invalid action. Must be one of {valid_actions}")
    if kill_switch.is_active and request.action == "start":
        raise HTTPException(status_code=403, detail="Cannot start bot while Emergency Kill Switch is active.")

    status_map = {"start": "Running", "pause": "Paused", "stop": "Stopped"}
    new_status = status_map[request.action]

    bot_found = False
    for bot in ACTIVE_BOTS:
        if bot["id"] == bot_id:
            bot["status"] = new_status
            bot_found = True
            break

    if not bot_found:
        return {"status": "error", "message": "Bot not found"}

    try:
        await session.execute(text("""
            INSERT INTO bot_status (bot_id, status, updated_at)
            VALUES (:bot_id, :status, NOW())
            ON CONFLICT (bot_id) DO UPDATE
                SET status     = EXCLUDED.status,
                    updated_at = EXCLUDED.updated_at
        """), {"bot_id": bot_id, "status": new_status})
        await session.commit()
    except Exception as e:
        logger.error(f"Failed to write bot status for bot {bot_id}: {e}")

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

@app.post("/api/bots/{bot_id}/settings")
async def update_bot_settings(
    bot_id:  int,
    payload: BotSettingsPayload,
    session: AsyncSession = Depends(get_db_session),
):
    await session.execute(text("""
        INSERT INTO bot_configs
            (bot_id, investment_amount, grid_lower, grid_upper, grids,
             stop_loss_pct, take_profit_pct, auto_compound)
        VALUES (:id, :inv, :gl, :gu, :g, :sl, :tp, :ac)
        ON CONFLICT (bot_id) DO UPDATE SET
            investment_amount = EXCLUDED.investment_amount,
            grid_lower        = EXCLUDED.grid_lower,
            grid_upper        = EXCLUDED.grid_upper,
            grids             = EXCLUDED.grids,
            stop_loss_pct     = EXCLUDED.stop_loss_pct,
            take_profit_pct   = EXCLUDED.take_profit_pct,
            auto_compound     = EXCLUDED.auto_compound
    """), {
        "id": bot_id, "inv": payload.investment_amount,
        "gl": payload.grid_lower,  "gu": payload.grid_upper,
        "g":  payload.grids,       "sl": payload.stop_loss_pct,
        "tp": payload.take_profit_pct, "ac": payload.auto_compound,
    })
    await session.commit()
    return {"status": "success"}

@app.get("/api/portfolio/performance")
async def get_portfolio_performance(session: AsyncSession = Depends(get_db_session)):
    result = await session.execute(text("""
        SELECT DATE(timestamp) as date, SUM(price * quantity) as volume
        FROM order_executions
        WHERE status = 'filled'
        GROUP BY DATE(timestamp)
        ORDER BY date ASC LIMIT 30
    """))
    rows = result.mappings().fetchall()

    if not rows:
        base_date = datetime.utcnow() - timedelta(days=7)
        return [
            {"date": (base_date + timedelta(days=i)).strftime("%b %d"), "net": 10000 + (i * 150)}
            for i in range(7)
        ]

    chart_data = []
    base_equity = 10000.0
    for row in rows:
        base_equity += float(row["volume"]) * 0.01
        chart_data.append({"date": row["date"].strftime("%b %d"), "net": round(base_equity, 2)})
    return chart_data

@app.get("/api/trades")
async def get_recent_trades(session: AsyncSession = Depends(get_db_session)):
    try:
        result = await session.execute(text("""
            SELECT id, symbol, side, price, quantity, status, created_at as timestamp
            FROM order_executions
            ORDER BY created_at DESC LIMIT 20
        """))
        rows = result.mappings().fetchall()
        return [
            {
                "id":     row["id"],
                "pair":   row["symbol"],
                "type":   "Crypto",
                "icon":   row["symbol"][0],
                "iconBg": "bg-indigo-500/20 text-indigo-500",
                "side":   row["side"].upper(),
                "entry":  f"${float(row['price']):,.2f}",
                "exit":   "—",
                "pnl":    "—",
                "status": row["status"].capitalize(),
                "date":   row["timestamp"].strftime("%b %d, %H:%M") if row["timestamp"] else "Live",
            }
            for row in rows
        ]
    except Exception as e:
        logger.error(f"Failed to fetch trades: {e}")
        return []

@app.get("/api/orders")
async def get_orders(session: AsyncSession = Depends(get_db_session)):
    try:
        result = await session.execute(text("""
            SELECT id, symbol, side, order_type, price, quantity, status, created_at as timestamp
            FROM order_executions
            ORDER BY created_at DESC LIMIT 50
        """))
        orders = []
        for row in result.mappings().fetchall():
            total_val  = float(row["price"]) * float(row["quantity"])
            status     = row["status"].capitalize()
            filled_pct = 100 if status == "Filled" else (0 if status in ["Cancelled", "Canceled"] else 50)
            orders.append({
                "id":        row["id"],
                "date":      row["timestamp"].strftime("%b %d, %Y") if row["timestamp"] else "Today",
                "time":      row["timestamp"].strftime("%H:%M:%S")  if row["timestamp"] else "--:--:--",
                "pair":      row["symbol"],
                "icon":      "bg-indigo-500",
                "type":      row["order_type"].capitalize(),
                "side":      row["side"].upper(),
                "price":     f"${float(row['price']):,.2f}",
                "amount":    f"{float(row['quantity'])}",
                "filledPct": filled_pct,
                "total":     f"${total_val:,.2f}",
                "status":    status,
            })
        return orders
    except Exception as e:
        logger.error(f"Failed to fetch orders: {e}")
        return []

@app.get("/api/positions")
async def get_active_positions(session: AsyncSession = Depends(get_db_session)):
    try:
        result = await session.execute(text("""
            SELECT
                symbol,
                SUM(CASE WHEN side = 'BUY' THEN quantity ELSE -quantity END) as net_qty,
                AVG(price) as avg_entry
            FROM order_executions
            GROUP BY symbol
            HAVING SUM(CASE WHEN side = 'BUY' THEN quantity ELSE -quantity END) != 0
        """))
        return [
            {
                "symbol":    row["symbol"],
                "net_qty":   float(row["net_qty"]),
                "avg_entry": float(row["avg_entry"]),
            }
            for row in result.mappings().fetchall()
        ]
    except Exception as e:
        logger.error(f"Position fetch failed: {e}")
        return []

@app.post("/api/emergency-stop")
async def trigger_emergency_stop(
    background_tasks: BackgroundTasks,
    session: AsyncSession = Depends(get_db_session),
    _:       None        = Depends(verify_local_access),
):
    logger.critical("Emergency stop requested via API!")
    active_symbols = ["BTCUSDT", "ETHUSDT", "SOLUSDT"]
    background_tasks.add_task(kill_switch.trigger_emergency_stop, active_symbols)

    try:
        await _set_kill_switch_flag(session, active=True)
        await session.execute(text("""
            UPDATE order_executions
            SET status = 'CANCELED'
            WHERE status NOT IN ('CANCELED', 'FILLED')
        """))
        await session.commit()
        logger.info("Kill switch flag set in DB. All open orders marked as cancelled.")
    except Exception as e:
        logger.error(f"Failed to update DB on emergency stop: {e}")

    return {
        "status":           "emergency_stop_activated",
        "message":          "Kill switch written to DB. Trading engine will halt within 5 seconds.",
        "affected_symbols": active_symbols,
    }

@app.post("/api/emergency-reset")
async def reset_emergency_stop(
    session: AsyncSession = Depends(get_db_session),
    _:       None        = Depends(verify_local_access),
):
    """Deactivates the kill switch. The engine picks up the DB change within 5 seconds."""
    logger.warning("Emergency stop RESET requested via API.")
    kill_switch.reset()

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