import re

import httpx

from core.config.settings import settings
from core.logging import setup_logger

logger = setup_logger("SymbolValidator")

# 1-character bases exist on Binance Futures (e.g. MUSDT, WUSDT, TUSDT).
_SYMBOL_FORMAT = re.compile(r"^[A-Z0-9]{1,15}(?:USDT|USDC)$")


def is_well_formed_symbol(symbol: str) -> bool:
    """Cheap, local format check — catches obvious garbage before any network call."""
    return bool(_SYMBOL_FORMAT.match(symbol))


async def get_live_price(symbol: str) -> "float | None":
    """
    Returns the current Binance Futures mark/last price for a
    well-formed symbol, or None if the symbol doesn't exist or the
    request fails. Shared by symbol_exists_on_binance (below) and by
    Create Bot's grid-bounds auto-sizing (apps/api/api_server.py).
    """
    if not is_well_formed_symbol(symbol):
        return None

    url = f"{settings.binance_rest_base}/fapi/v1/ticker/price"
    try:
        async with httpx.AsyncClient(timeout=settings.HTTP_TIMEOUT_SECONDS) as client:
            response = await client.get(url, params={"symbol": symbol})
            if response.status_code != 200:
                return None
            # Binance returns HTTP 200 with an empty {} body for an
            # unrecognized symbol rather than an error status — confirmed
            # directly against testnet (MATICUSDT, which isn't listed on
            # futures testnet, returns 200 {} ; BTCUSDT returns 200 with a
            # real price). A relying-on-status-code-alone check would
            # silently accept typos.
            body = response.json()
            if not isinstance(body, dict) or "price" not in body:
                return None
            return float(body["price"])
    except Exception as e:
        logger.error(f"Live price request failed for {symbol}: {e}")
        return None


async def symbol_exists_on_binance(symbol: str) -> bool:
    """
    Confirms a symbol is a real, currently-tradeable Binance Futures pair
    via a public (unauthenticated) REST call, before it's ever handed to
    the WebSocket adapter. Without this check, a typo added to the
    watchlist could make Binance reject the *entire* combined-stream
    connection it's mixed into, breaking live prices for every symbol,
    not just the bad one.
    """
    return await get_live_price(symbol) is not None
