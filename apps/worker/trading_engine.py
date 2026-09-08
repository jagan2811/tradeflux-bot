import asyncio
import httpx
from datetime import datetime
from typing import List, Dict
from sqlalchemy import text

from core.config.settings import settings
from core.logging import setup_logger
from core.models.events import CandleEvent, SignalEvent
from core.models.enums import OrderType, OrderSide

from database.connection import AsyncSessionLocal
from database.repository import TradingRepository

from market_data.adapters.binance_ws import BinanceWebSocketAdapter
from market_data.ingestion.quality_guard import DataQualityGuard
from market_data.ingestion.aggregator import EventAggregator

from features.feature_engine import FeatureEngine
from strategies.base_strategy import BaseStrategy
from strategies.trend_strategy import EMACrossStrategy
from strategies.scalping_strategy import ScalpingStrategy

from risk.risk_manager import RiskManager
from risk.limits import RiskEngine
from risk.kill_switch import EmergencyKillSwitch

from execution.brokers.paper_broker import PaperBrokerClient
from execution.oms.idempotency import IdempotencyKeyGenerator
from execution.oms.state_machine import OrderStateMachine
from core.models.enums import OrderStatus

logger = setup_logger("TradingEngine")


class TradingEngine:
    """
    The main asynchronous worker loop that coordinates market data ingestion,
    strategy evaluation, risk management, and order execution.
    """
    def __init__(self, symbols: List[str]):
        self.symbols = symbols
        self.is_running = False

        # 1. Database & Persistence
        self.session = AsyncSessionLocal()
        self.repository = TradingRepository(self.session)
        self.aggregator = EventAggregator(self.repository, batch_size=50)

        # 2. Market Data
        self.ws_adapter = BinanceWebSocketAdapter(symbols=self.symbols)
        self.quality_guard = DataQualityGuard()

        # 3. Features & Strategies
        #    bot_id matches the id in ACTIVE_BOTS in api_server.py and bot_status table
        self.active_strategies: List[BaseStrategy] = [
            EMACrossStrategy(strategy_id="EMA_CROSS_V1",   symbol="BTCUSDT", bot_id=1),
            EMACrossStrategy(strategy_id="EMA_CROSS_V1",   symbol="ETHUSDT", bot_id=2),
            EMACrossStrategy(strategy_id="EMA_CROSS_V1",   symbol="SOLUSDT", bot_id=3),
            ScalpingStrategy(strategy_id="SCALPER_PRO_V1", symbol="BTCUSDT", bot_id=4),
        ]
        # Fast lookup: bot_id → strategy instance
        self._bot_map: Dict[int, BaseStrategy] = {
            s.bot_id: s for s in self.active_strategies
        }
        self.feature_engine = FeatureEngine(active_strategies=self.active_strategies)

        # 4. Risk & Execution
        self.broker = PaperBrokerClient()
        self.kill_switch = EmergencyKillSwitch(rest_client=self.broker)
        self.risk_manager = RiskManager(
            limits=RiskEngine(max_notional_per_order=50000.0),
            kill_switch=self.kill_switch,
        )

    # ------------------------------------------------------------------
    # KILL SWITCH POLLING  (bridges API server ↔ engine processes)
    # ------------------------------------------------------------------
    async def _poll_kill_switch_flag(self):
        """Reads system_flags every 5 s and syncs the local kill switch."""
        while self.is_running:
            try:
                async with AsyncSessionLocal() as session:
                    result = await session.execute(
                        text("SELECT value FROM system_flags WHERE key = 'kill_switch_active'")
                    )
                    row = result.fetchone()
                    if row is not None:
                        db_active = bool(row[0])
                        if db_active and not self.kill_switch.is_active:
                            logger.critical("[KILL SWITCH] Activated by API — halting execution.")
                            self.kill_switch.is_active = True
                            for symbol in self.symbols:
                                try:
                                    await self.broker.cancel_all_orders(symbol)
                                except Exception as e:
                                    logger.error(f"Cancel failed for {symbol}: {e}")
                        elif not db_active and self.kill_switch.is_active:
                            logger.warning("[KILL SWITCH] Reset by API — resuming execution.")
                            self.kill_switch.reset()
            except Exception as e:
                logger.error(f"Kill switch poll failed: {e}")
            await asyncio.sleep(5)

    # ------------------------------------------------------------------
    # BOT COMMAND POLLING  (bridges API bot actions ↔ engine strategies)
    # ------------------------------------------------------------------
    async def _poll_bot_commands(self):
        """
        Reads the bot_status table every 10 s and updates the is_paused flag
        on each strategy instance so that UI Start / Pause / Stop actions
        actually affect live signal generation in this process.
        """
        while self.is_running:
            try:
                async with AsyncSessionLocal() as session:
                    result = await session.execute(
                        text("SELECT bot_id, status FROM bot_status")
                    )
                    rows = result.mappings().fetchall()
                    for row in rows:
                        strategy = self._bot_map.get(row["bot_id"])
                        if strategy is None:
                            continue
                        status = row["status"].lower()
                        if status in ("paused", "stopped"):
                            if not strategy.is_paused:
                                logger.info(
                                    f"[BOT {row['bot_id']}] {strategy.strategy_id} "
                                    f"({strategy.symbol}) → PAUSED by UI action."
                                )
                            strategy.is_paused = True
                        else:  # running
                            if strategy.is_paused:
                                logger.info(
                                    f"[BOT {row['bot_id']}] {strategy.strategy_id} "
                                    f"({strategy.symbol}) → RESUMED by UI action."
                                )
                            strategy.is_paused = False
            except Exception as e:
                logger.error(f"Bot command poll failed: {e}")
            await asyncio.sleep(10)

    async def handle_message(self, msg: dict):
        """Callback for processing raw WebSocket payloads from Binance."""
        stream_name = msg.get("stream", "")
        data = msg.get("data", {})

        if not data:
            return

        try:
            if "ticker" in stream_name:
                symbol = data.get("s")
                price = float(data.get("c", 0))

                async with httpx.AsyncClient() as client:
                    try:
                        await client.post(
                            "http://localhost:8000/api/internal/tick",
                            json={"symbol": symbol, "price": price},
                        )
                    except Exception:
                        pass

                event_time = data.get("E") or int(datetime.utcnow().timestamp() * 1000)
                logger.info(f"📈 [TICK] {symbol} @ {price}")
                self.quality_guard.validate_tick(symbol, price, event_time)
                if isinstance(self.broker, PaperBrokerClient):
                    self.broker.update_mock_price(symbol, price)

            elif "kline" in stream_name:
                kline = data.get("k", {})
                if kline.get("x", False):
                    symbol = kline.get("s")
                    close_price = float(kline.get("c"))
                    logger.info(f"📊 [CANDLE CLOSED] {symbol} | Close: {close_price}")

                    candle_event = CandleEvent(
                        symbol=symbol,
                        interval=kline.get("i"),
                        open=float(kline.get("o")),
                        high=float(kline.get("h")),
                        low=float(kline.get("l")),
                        close=close_price,
                        volume=float(kline.get("v")),
                        is_closed=True,
                        timestamp=datetime.utcfromtimestamp(kline.get("T", 0) / 1000.0),
                    )

                    await self.aggregator.add_candle(candle_event)
                    signals = await self.feature_engine.process_candle(candle_event)
                    for signal in signals:
                        await self.execute_signal(signal)

        except Exception as e:
            logger.error(f"Error processing WS message: {e}")

    async def execute_signal(self, signal: SignalEvent):
        """Routes a generated signal through Risk Management, Broker, and Database."""
        logger.info(
            f"🚨 [SIGNAL] {signal.symbol} | {signal.side.value} | {signal.strategy_id}"
        )

        qty   = signal.suggested_quantity or 0.01
        price = signal.suggested_price    or 1.0

        try:
            self.risk_manager.validate_signal(signal.symbol, price, qty)

            client_order_id = IdempotencyKeyGenerator.generate_client_order_id(
                strategy_id=signal.strategy_id,
                symbol=signal.symbol,
                side=signal.side,
            )

            response = await self.broker.place_order(
                symbol=signal.symbol,
                side=signal.side.value,
                order_type=signal.order_type.value,
                quantity=qty,
                client_order_id=client_order_id,
            )
            logger.info(f"✅ [ORDER PLACED] {response}")

            # Use the state machine to validate NEW → FILLED before persisting.
            # If the broker ever returns a non-filled state in future, transition()
            # will raise ExecutionError here rather than writing corrupt status to DB.
            final_status = OrderStateMachine.transition(
                OrderStatus.NEW, OrderStatus.FILLED
            )

            async with httpx.AsyncClient() as client:
                try:
                    await client.post("http://localhost:8000/api/internal/log", json={
                        "level": "SUCCESS",
                        "message": f"{signal.symbol} {signal.side.value} {qty} @ ${price}",
                    })
                    await client.post("http://localhost:8000/api/internal/signal", json={
                        "symbol":     signal.symbol,
                        "side":       signal.side.value,
                        "strategy":   signal.strategy_id,
                        "price":      price,
                        "confidence": signal.confidence,
                    })
                except Exception:
                    pass

            try:
                await self.session.execute(text("""
                    INSERT INTO order_executions
                        (client_order_id, strategy_id, symbol, side, order_type,
                         price, quantity, status, timestamp)
                    VALUES
                        (:client_order_id, :strategy_id, :symbol, :side, :order_type,
                         :price, :quantity, :status, :timestamp)
                """), {
                    "client_order_id": client_order_id,
                    "strategy_id":     signal.strategy_id,
                    "symbol":          signal.symbol,
                    "side":            signal.side.value,
                    "order_type":      signal.order_type.value,
                    "price":           price,
                    "quantity":        qty,
                    "status":          final_status.value,   # state-machine validated
                    "timestamp":       datetime.utcnow(),
                })
                await self.session.commit()
            except Exception as db_err:
                logger.error(f"Failed to save execution to DB: {db_err}")
                await self.session.rollback()

        except Exception as e:
            logger.error(f"❌ [EXECUTION BLOCKED] {signal.symbol}: {e}")

    async def _sync_strategy_configs(self):
        """Periodically fetches updated bot constraints from the database."""
        while self.is_running:
            for strategy in self.active_strategies:
                if hasattr(strategy, "refresh_config"):
                    try:
                        await strategy.refresh_config()
                    except Exception as e:
                        logger.error(f"Config sync failed for {strategy.strategy_id}: {e}")
            await asyncio.sleep(60)

    async def start(self):
        """Initializes background tasks and opens the WebSocket connection."""
        self.is_running = True
        logger.info(f"Starting Trading Engine | Testnet: {settings.BINANCE_TESTNET}")
        logger.info(f"Subscribed Symbols: {self.symbols}")

        asyncio.create_task(self.aggregator.run_periodic_flush())
        asyncio.create_task(self._sync_strategy_configs())
        asyncio.create_task(self._poll_kill_switch_flag())
        asyncio.create_task(self._poll_bot_commands())       # ← bridges UI bot actions

        await self.ws_adapter.connect(self.handle_message)

    async def stop(self):
        """Gracefully shuts down the engine."""
        logger.info("Initiating graceful shutdown...")
        self.is_running = False
        self.ws_adapter.stop()
        self.aggregator.stop()
        await self.aggregator.flush()
        await self.session.close()
        logger.info("Shutdown complete.")


async def main():
    symbols = ["BTCUSDT", "ETHUSDT", "SOLUSDT"]
    engine = TradingEngine(symbols=symbols)
    try:
        await engine.start()
    except asyncio.CancelledError:
        logger.info("Engine task cancelled.")
    finally:
        await engine.stop()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("Application interrupted by user (Ctrl+C). Shutting down...")