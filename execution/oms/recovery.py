from dataclasses import dataclass
from typing import Dict, List, Optional, Sequence

# Fee assets that are already (close enough to) US dollars. A fee charged in
# anything else (BNB fee discount) can't be added to USD P/L as-is.
_USD_FEE_ASSETS = {"USDT", "USDC", "FDUSD", "BUSD"}


@dataclass
class ClosingFills:
    quantity: float
    avg_price: float
    fee: float              # USD-denominated fees only (see non_usd_fee_assets)
    last_time_ms: int
    order_ids: List[str]
    non_usd_fee_assets: List[str]


def match_closing_fills(position_side: str, size: float, trades: Sequence[Dict]) -> Optional[ClosingFills]:
    """
    The broker fills that closed a position of `size` on `position_side`
    ('LONG'/'SHORT'), from this account's trades on the symbol since the
    position opened (oldest first, Binance userTrades shape: side, qty,
    price, commission, commissionAsset, time, orderId).

    Takes closing-side fills in time order until they add up to the full
    size; returns None if they don't (still partly open on the broker, or
    closed some other way we can't see) -- in that case nothing should be
    booked automatically.
    """
    closing_side = "SELL" if position_side == "LONG" else "BUY"
    remaining = size
    qty_total = notional = fee = 0.0
    last_time_ms = 0
    order_ids: List[str] = []
    other_assets: List[str] = []

    for t in trades:
        if t["side"] != closing_side:
            continue
        qty = min(float(t["qty"]), remaining)
        if qty <= 0:
            break
        share = qty / float(t["qty"])
        qty_total += qty
        notional += qty * float(t["price"])
        asset = (t.get("commissionAsset") or "USDT").upper()
        if asset in _USD_FEE_ASSETS:
            fee += float(t["commission"]) * share
        elif asset not in other_assets:
            other_assets.append(asset)
        last_time_ms = max(last_time_ms, int(t["time"]))
        order_id = str(t["orderId"])
        if order_id not in order_ids:
            order_ids.append(order_id)
        remaining -= qty
        if remaining <= size * 1e-6:
            break

    if qty_total <= 0 or remaining > size * 1e-6:
        return None
    return ClosingFills(
        quantity=qty_total,
        avg_price=notional / qty_total,
        fee=fee,
        last_time_ms=last_time_ms,
        order_ids=order_ids,
        non_usd_fee_assets=other_assets,
    )
