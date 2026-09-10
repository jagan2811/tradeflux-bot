"""
One-off remediation: places the missing SL/TP bracket orders for open
positions whose original bracket placement silently failed due to the
now-fixed oco_group bug in LiveBrokerClient.place_order (see commit
b4b5164) and were later marked EXPIRED by trading_engine.py's own
reconciliation loop -- leaving those positions open on the exchange with
no stop-loss/take-profit protection at all.

Each affected position's intended TP/SL prices are already computed and
stored on the positions table (set once at entry, never successfully
placed as real orders) -- this places real STOP_MARKET/TAKE_PROFIT_MARKET
orders at those exact prices, under a fresh client_order_id (the original
NXS_EXIT_<id>_SL/TP ids are now permanently EXPIRED and can't be reused
under the DB's unique constraint on client_order_id).

Confirmed via direct DB query before writing this: positions 535-539 are
OPEN with no live (status=NEW) SL/TP order for their id. Edit
TARGET_POSITION_IDS below if the affected set has changed since.

Usage (module form -- see scripts/bootstrap_db.py's docstring for why):
    python -m scripts.replace_missing_brackets
"""
import asyncio

from core.config.settings import settings
from core.logging import setup_logger
from core.models.enums import OrderSide, OrderType, OrderStatus, PositionStatus
from database.connection import AsyncSessionLocal
from database.repository import TradingRepository
from database.models.position import Position
from execution.brokers.binance_rest import BinanceRestClient
from execution.oms.idempotency import IdempotencyKeyGenerator

logger = setup_logger("ReplaceMissingBrackets")

TARGET_POSITION_IDS = [535, 536, 537, 538, 539]


async def _find_next_free_client_order_id(repo: TradingRepository, position_id: int, leg: str) -> str:
    """Same numbered-retry convention _flatten_position uses: walk forward
    past ids that already exist (dead or alive) to the first unused one."""
    base = IdempotencyKeyGenerator.generate_exit_order_id(position_id, leg)
    candidate = base
    attempt = 1
    while await repo.get_order_by_client_id(candidate) is not None:
        attempt += 1
        candidate = f"{base}_R{attempt}"
    return candidate


async def main() -> None:
    if settings.TRADING_MODE != "live":
        print(f"TRADING_MODE is '{settings.TRADING_MODE}', not 'live' -- refusing to run against a non-live broker.")
        return

    async with AsyncSessionLocal() as session:
        positions = []
        for pid in TARGET_POSITION_IDS:
            pos = await session.get(Position, pid)
            if pos is None:
                print(f"pos={pid}: not found -- skipping.")
                continue
            if pos.status != PositionStatus.OPEN:
                print(f"pos={pid}: not OPEN (status={pos.status.value}) -- skipping.")
                continue
            positions.append(pos)

    if not positions:
        print("Nothing to do.")
        return

    print("About to place real SL/TP orders on the exchange for:")
    for pos in positions:
        print(
            f"  pos={pos.id} {pos.symbol} {pos.side.value} size={pos.size} "
            f"SL={pos.stop_loss_price} TP={pos.take_profit_price}"
        )
    confirm = input("\nType 'protect' to proceed: ").strip()
    if confirm != "protect":
        print("Aborted -- no orders placed.")
        return

    client = BinanceRestClient()
    await client.start()
    try:
        for pos in positions:
            is_long = pos.side.value == "LONG"
            exit_side = OrderSide.SELL if is_long else OrderSide.BUY

            for leg, order_type, trigger in (
                ("SL", OrderType.STOP_MARKET, pos.stop_loss_price),
                ("TP", OrderType.TAKE_PROFIT_MARKET, pos.take_profit_price),
            ):
                if trigger is None:
                    print(f"  pos={pos.id} {leg}: no trigger price stored -- skipping.")
                    continue

                async with AsyncSessionLocal() as session:
                    repo = TradingRepository(session)
                    client_order_id = await _find_next_free_client_order_id(repo, pos.id, leg)
                    await repo.create_pending_order({
                        "client_order_id": client_order_id,
                        "bot_id": pos.bot_id,
                        "strategy_id": pos.strategy_id,
                        "symbol": pos.symbol,
                        "side": exit_side,
                        "order_type": order_type,
                        "status": OrderStatus.PENDING_NEW,
                        "price": trigger,
                        "quantity": pos.size,
                        "position_id": pos.id,
                    })

                # Mirrors OrderManager._place_and_track exactly: write-ahead
                # PENDING_NEW above, then the broker call, then NEW on ack
                # or a review_reason (left PENDING_NEW) on failure so the
                # real engine's own reconciliation can still pick it up.
                try:
                    ack = await client.place_order(
                        symbol=pos.symbol, side=exit_side.value, order_type=order_type.value,
                        quantity=pos.size, client_order_id=client_order_id,
                        stop_price=trigger, reduce_only=True,
                    )
                    exchange_order_id = ack.get("exchange_order_id") or ack.get("orderId")
                    async with AsyncSessionLocal() as session:
                        repo = TradingRepository(session)
                        await repo.update_order(
                            client_order_id,
                            exchange_order_id=str(exchange_order_id) if exchange_order_id else None,
                            status=OrderStatus.NEW,
                        )
                    print(f"  pos={pos.id} {leg}: placed OK as {client_order_id} (exchange_order_id={exchange_order_id})")
                except Exception as e:
                    async with AsyncSessionLocal() as session:
                        repo = TradingRepository(session)
                        await repo.update_order(client_order_id, review_reason=f"remediation place failed: {e}")
                    print(f"  pos={pos.id} {leg}: FAILED - {e}")
    finally:
        await client.stop()

    print("\nDone.")


if __name__ == "__main__":
    asyncio.run(main())
