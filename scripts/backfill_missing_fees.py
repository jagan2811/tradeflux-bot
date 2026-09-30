"""
One-off repair: books the Binance fee of every filled order the ledger
recorded fee-free.

Until batch 17, an order that filled while the engine was down (e.g. a
take-profit during an outage) was settled on restart from the order's
status alone, which carries no fee -- so the ledger missed it (confirmed
live: 53 take-profits, $7.62). This fetches each such order's trades from
Binance and books their fee: on the order, and on its position (an entry's
fee on commission_paid; an exit's taken off realized_pnl, where exit fees
live).

Dry run by default. With --apply, first writes every row it changes to
logs/fee_backfill_<time>.csv.

Usage:
    python -m scripts.backfill_missing_fees            # show what would change
    python -m scripts.backfill_missing_fees --apply
"""
import argparse
import asyncio
import csv
from datetime import datetime
from pathlib import Path

from sqlalchemy import text

from database.connection import AsyncSessionLocal
from database.repository import TradingRepository
from execution.brokers.binance_rest import BinanceRestClient

LOG_DIR = Path(__file__).resolve().parent.parent / "logs"


async def find_missing(client: BinanceRestClient) -> list:
    async with AsyncSessionLocal() as session:
        rows = (await session.execute(text("""
            SELECT id, client_order_id, exchange_order_id, symbol, position_id,
                   client_order_id LIKE :exit_like AS is_exit
            FROM order_executions
            WHERE COALESCE(commission_paid, 0) = 0 AND COALESCE(filled_quantity, 0) > 0
              AND exchange_order_id IS NOT NULL AND position_id IS NOT NULL
            ORDER BY id
        """), {"exit_like": TradingRepository.EXIT_ORDER_ID_LIKE})).mappings().fetchall()
    found = []
    for row in rows:
        trades = await client.get_order_trades(row["symbol"], row["exchange_order_id"])
        fee = sum(float(t.get("commission", 0) or 0) for t in trades)
        if fee > 0:
            found.append({**row, "fee": fee})
    return found


async def apply(found: list) -> None:
    LOG_DIR.mkdir(exist_ok=True)
    backup = LOG_DIR / f"fee_backfill_{datetime.now():%Y%m%d_%H%M%S}.csv"
    async with AsyncSessionLocal() as session:
        position_ids = [r["position_id"] for r in found]
        before = (await session.execute(text(
            "SELECT id, commission_paid, realized_pnl FROM positions WHERE id = ANY(:ids)"
        ), {"ids": position_ids})).mappings().fetchall()
        with backup.open("w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(["order_id", "client_order_id", "position_id", "fee",
                             "position_commission_paid_before", "position_realized_pnl_before"])
            by_id = {b["id"]: b for b in before}
            for r in found:
                b = by_id.get(r["position_id"], {})
                writer.writerow([r["id"], r["client_order_id"], r["position_id"], r["fee"],
                                 b.get("commission_paid"), b.get("realized_pnl")])
        for r in found:
            await session.execute(text(
                "UPDATE order_executions SET commission_paid = :fee WHERE id = :id AND COALESCE(commission_paid, 0) = 0"
            ), {"fee": r["fee"], "id": r["id"]})
            column = "realized_pnl" if r["is_exit"] else "commission_paid"
            sign = "-" if r["is_exit"] else "+"
            await session.execute(text(
                f"UPDATE positions SET {column} = COALESCE({column}, 0) {sign} :fee WHERE id = :id"
            ), {"fee": r["fee"], "id": r["position_id"]})
        await session.commit()
    print(f"Applied. Backup of the changed rows: {backup}")


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--apply", action="store_true", help="write the fees (default: dry run)")
    args = parser.parse_args()

    client = BinanceRestClient()
    found = await find_missing(client)
    exits = [r for r in found if r["is_exit"]]
    print(f"{len(found)} filled orders recorded without their fee "
          f"({len(exits)} exits, {len(found) - len(exits)} entries), ${sum(r['fee'] for r in found):.4f} in total.")
    for r in found[:10]:
        print(f"  {r['client_order_id']:<24} {r['symbol']:<14} fee {r['fee']:.5f}")
    if len(found) > 10:
        print(f"  ... and {len(found) - 10} more")
    if args.apply and found:
        await apply(found)
    elif found:
        print("Dry run: nothing changed. Run again with --apply to book these fees.")


if __name__ == "__main__":
    asyncio.run(main())
