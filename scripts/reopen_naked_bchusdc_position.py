"""
One-off remediation for position 573 (BCHUSDC, bot_id=11).

Root cause (fixed in execution/oms/order_manager.py / database/repository.py,
see the commit alongside this script): a race between Binance's own
user-data-stream fill notification and the synchronous REST ack for this
position's entry order caused the entry fill's execution report to be
processed a second time, which OrderManager misrouted into _handle_exit_fill
(since position_id was already set by the first, real processing) -- closing
the position locally at a fabricated $0.00 PnL and cancelling its just-placed
SL/TP brackets as a side effect. Confirmed directly against Binance:

  - Entry order NXS_3061c007605d3569: FILLED, qty=0.275, avgPrice=227.67
  - SL order NXS_EXIT_573_SL:          CANCELED (never filled)
  - TP order NXS_EXIT_573_TP:          CANCELED (never filled)
  - Binance's live positionRisk for BCHUSDC: STILL OPEN, 0.275 @ 227.67

So the position never actually closed on the exchange -- it's been trading
completely unprotected (no SL/TP) since. This script:
  1. Re-verifies the above directly against Binance (aborts on any mismatch).
  2. Reopens position 573 in the DB (status=OPEN, realized_pnl reset to 0 --
     nothing was really realized) so it matches reality.
  3. Marks the two dead SL/TP order rows CANCELED locally (matching Binance).
  4. Places fresh STOP_MARKET/TAKE_PROFIT_MARKET brackets at the position's
     already-computed stop_loss_price/take_profit_price, under new
     numbered-retry client_order_ids (the originals are permanently dead).

Usage (module form -- see scripts/bootstrap_db.py's docstring for why):
    python -m scripts.reopen_naked_bchusdc_position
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

logger = setup_logger("ReopenNakedBCHUSDC")

POSITION_ID = 573
ENTRY_CLIENT_ORDER_ID = "NXS_3061c007605d3569"
DEAD_BRACKET_CLIENT_ORDER_IDS = ["NXS_EXIT_573_SL", "NXS_EXIT_573_TP"]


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
        pos = await session.get(Position, POSITION_ID)
        if pos is None:
            print(f"pos={POSITION_ID}: not found -- nothing to do.")
            return
        if pos.status != PositionStatus.CLOSED:
            print(f"pos={POSITION_ID}: not CLOSED (status={pos.status.value}) -- refusing to run (already handled?).")
            return

    print(f"DB position {POSITION_ID}: {pos.symbol} {pos.side.value} size={pos.size} "
          f"entry={pos.avg_entry_price} SL={pos.stop_loss_price} TP={pos.take_profit_price} (status={pos.status.value})")

    client = BinanceRestClient()
    await client.start()
    try:
        entry = await client.get_order(pos.symbol, ENTRY_CLIENT_ORDER_ID)
        real_positions = await client.get_positions()
        live = next((p for p in real_positions if p.get("symbol") == pos.symbol and float(p.get("positionAmt", 0)) != 0), None)

        print(f"\nBinance entry order: {entry}")
        print(f"Binance live position: {live}")

        if entry is None or entry.get("status") != "FILLED":
            print("\nEntry order isn't FILLED on Binance -- aborting, something's changed since diagnosis.")
            return
        if live is None:
            print(f"\nBinance shows no open {pos.symbol} position anymore -- aborting, it may already be closed for real.")
            return
        if abs(float(live["positionAmt"]) - pos.size) > 1e-6 or abs(float(live["entryPrice"]) - pos.avg_entry_price) > 0.01:
            print(f"\nBinance's live size/entry don't match the DB row -- aborting for manual review.")
            return

        for coid in DEAD_BRACKET_CLIENT_ORDER_IDS:
            state = await client.get_order(pos.symbol, coid)
            print(f"Binance bracket {coid}: {state}")
            if state is None or state.get("status") not in ("CANCELED", "REJECTED", "EXPIRED"):
                print(f"\n{coid} isn't confirmed dead on Binance -- aborting for manual review.")
                return

        print(
            f"\nAbout to (1) reopen position {POSITION_ID} in the DB and "
            f"(2) place fresh SL={pos.stop_loss_price} / TP={pos.take_profit_price} "
            f"orders on the real exchange for {pos.symbol} size={pos.size}."
        )
        confirm = input("\nType 'protect' to proceed: ").strip()
        if confirm != "protect":
            print("Aborted -- no changes made.")
            return

        async with AsyncSessionLocal() as session:
            repo = TradingRepository(session)
            await repo.update_position(POSITION_ID, status=PositionStatus.OPEN, closed_at=None, realized_pnl=0.0)
            for coid in DEAD_BRACKET_CLIENT_ORDER_IDS:
                await repo.update_order(coid, status=OrderStatus.CANCELED, review_reason="confirmed dead on Binance by remediation script")
        print(f"pos={POSITION_ID}: reopened in DB; dead bracket rows marked CANCELED.")

        is_long = pos.side.value == "LONG"
        exit_side = OrderSide.SELL if is_long else OrderSide.BUY
        for leg, order_type, trigger in (
            ("SL", OrderType.STOP_MARKET, pos.stop_loss_price),
            ("TP", OrderType.TAKE_PROFIT_MARKET, pos.take_profit_price),
        ):
            if trigger is None:
                print(f"  pos={POSITION_ID} {leg}: no trigger price stored -- skipping.")
                continue

            async with AsyncSessionLocal() as session:
                repo = TradingRepository(session)
                client_order_id = await _find_next_free_client_order_id(repo, POSITION_ID, leg)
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
                    "position_id": POSITION_ID,
                })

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
                print(f"  pos={POSITION_ID} {leg}: placed OK as {client_order_id} (exchange_order_id={exchange_order_id})")
            except Exception as e:
                async with AsyncSessionLocal() as session:
                    repo = TradingRepository(session)
                    await repo.update_order(client_order_id, review_reason=f"remediation place failed: {e}")
                print(f"  pos={POSITION_ID} {leg}: FAILED - {e}")
    finally:
        await client.stop()

    print("\nDone. Restart trading_engine.py so its in-memory PositionStore picks up the reopened position.")


if __name__ == "__main__":
    asyncio.run(main())
