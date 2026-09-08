import re

import httpx

from core.config.settings import settings
from core.logging import setup_logger

logger = setup_logger("SymbolValidator")

_SYMBOL_FORMAT = re.compile(r"^[A-Z0-9]{2,15}USDT$")


def is_well_formed_symbol(symbol: str) -> bool:
    """Cheap, local format check — catches obvious garbage before any network call."""
    return bool(_SYMBOL_FORMAT.match(symbol))


async def symbol_exists_on_binance(symbol: str) -> bool:
    """
    Confirms a symbol is a real, currently-tradeable Binance Futures pair
    via a public (unauthenticated) REST call, before it's ever handed to
    the WebSocket adapter. Without this check, a typo added to the
    watchlist could make Binance reject the *entire* combined-stream
    connection it's mixed into, breaking live prices for every symbol,
    not just the bad one.
    """
    if not is_well_formed_symbol(symbol):
        return False

    url = f"{settings.binance_rest_base}/fapi/v1/ticker/price"
    try:
        async with httpx.AsyncClient(timeout=settings.HTTP_TIMEOUT_SECONDS) as client:
            response = await client.get(url, params={"symbol": symbol})
            if response.status_code != 200:
                return False
            # Binance returns HTTP 200 with an empty {} body for an
            # unrecognized symbol rather than an error status — confirmed
            # directly against testnet (MATICUSDT, which isn't listed on
            # futures testnet, returns 200 {} ; BTCUSDT returns 200 with a
            # real price). A relying-on-status-code-alone check would
            # silently accept typos.
            body = response.json()
            return isinstance(body, dict) and "price" in body
    except Exception as e:
        logger.error(f"Symbol validation request failed for {symbol}: {e}")
        return False
