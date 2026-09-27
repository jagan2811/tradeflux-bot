import time
from typing import List, Optional

import httpx

from core.config.settings import settings
from core.logging import setup_logger
from core.models.events import CandleEvent
from core.time_utils import utcfromtimestamp

logger = setup_logger("BinanceKlines")


def parse_closed_klines(rows: list, symbol: str, interval: str, now_ms: int) -> List[CandleEvent]:
    """
    Turns a /fapi/v1/klines payload into closed CandleEvents, oldest first.
    Binance always returns the still-forming current candle as the last
    row; anything whose closeTime hasn't passed yet is dropped so a
    strategy is never warmed up on a partial bar. timestamp is the
    kline's closeTime -- the same field the live WS path uses (kline "T"),
    so a warmed-up candle and its live duplicate compare equal.
    """
    candles = []
    for row in rows:
        close_time_ms = int(row[6])
        if close_time_ms > now_ms:
            continue
        candles.append(CandleEvent(
            symbol=symbol,
            interval=interval,
            open=float(row[1]), high=float(row[2]),
            low=float(row[3]), close=float(row[4]),
            volume=float(row[5]),
            is_closed=True,
            timestamp=utcfromtimestamp(close_time_ms / 1000.0),
        ))
    return candles


async def fetch_closed_klines(
    symbol: str,
    interval: str = "1m",
    limit: int = 200,
    client: Optional[httpx.AsyncClient] = None,
) -> List[CandleEvent]:
    """
    Recent closed candles from Binance Futures' public klines endpoint
    (unauthenticated; weight 2 for limit 100-500). Used to warm a
    strategy's indicator history when it's loaded, instead of making it
    sit idle for its full lookback (51 minutes for Goal Hunter) on live
    1m candles. Returns [] on any failure -- the strategy then just warms
    up live, as it always did.
    """
    url = f"{settings.binance_rest_base}/fapi/v1/klines"
    params = {"symbol": symbol, "interval": interval, "limit": limit}
    try:
        if client is None:
            async with httpx.AsyncClient(timeout=settings.HTTP_TIMEOUT_SECONDS) as own_client:
                response = await own_client.get(url, params=params)
        else:
            response = await client.get(url, params=params)
        if response.status_code != 200:
            logger.warning(f"Kline warm-up fetch for {symbol} returned HTTP {response.status_code}.")
            return []
        return parse_closed_klines(response.json(), symbol, interval, int(time.time() * 1000))
    except Exception as e:
        logger.warning(f"Kline warm-up fetch for {symbol} failed: {e}")
        return []
