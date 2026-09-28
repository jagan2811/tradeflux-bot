"""
Downloads a logo for every coin the dashboard can show into
apps/frontend/assets/coins/ and writes manifest.json ({BASE: {file, name}}),
which the dashboard's CoinAvatar reads. Logos are served locally, so the
UI never depends on a third-party image host at runtime; re-run this after
adding bots on new coins (unknown coins simply keep their text initials).

    python -m scripts.fetch_coin_logos            # fetch missing logos
    python -m scripts.fetch_coin_logos --refresh  # re-download everything

Source order per base asset:
  1. CoinGecko, from an explicit id override (tickers that are ambiguous on
     CoinGecko -- e.g. Binance's AI is Sleepless AI, not a higher-ranked
     "AI" token), else the best-ranked coin in CoinGecko's top 1,250 whose
     symbol matches exactly;
  2. CoinCap's per-symbol icon.
"""
import argparse
import asyncio
import json
import re
from pathlib import Path
from typing import Dict, Optional, Set

import httpx
from sqlalchemy import text

from database.connection import AsyncSessionLocal

ROOT = Path(__file__).resolve().parents[1]
FRONTEND = ROOT / "apps" / "frontend"
OUT_DIR = FRONTEND / "assets" / "coins"
MANIFEST = OUT_DIR / "manifest.json"

QUOTE_ASSETS = ("FDUSD", "USDT", "USDC", "BUSD")
_MULTIPLIER = re.compile(r"^(1000000|10000|1000)(?=[A-Z])")

# Binance tickers whose best-ranked CoinGecko symbol match is a different coin.
COINGECKO_ID_OVERRIDES = {
    "AI": "sleepless-ai",
    "M": "memecore",
    "Q": "quack-ai",
    "BR": "bedrock-token",
    "UB": "unibase",
    "AKE": "akedo",
    "USELESS": "useless-3",
    "NIGHT": "midnight-3",
    "SUN": "sun-token",
    "JST": "just",
    "SKY": "sky",
    "SPX": "spx6900",
}


def base_asset(symbol: str) -> str:
    """BTCUSDT -> BTC, 1000PEPEUSDC -> PEPE (contract multiplier dropped)."""
    s = symbol.upper()
    for quote in QUOTE_ASSETS:
        if s.endswith(quote) and len(s) > len(quote):
            s = s[: -len(quote)]
            break
    return _MULTIPLIER.sub("", s)


async def dashboard_symbols() -> Set[str]:
    symbols: Set[str] = set(re.findall(r"'([A-Z0-9]{1,15}(?:USDT|USDC))'", (FRONTEND / "react-dashboard-light.html").read_text(encoding="utf-8")))
    async with AsyncSessionLocal() as session:
        for table in ("bots", "watchlist_symbols"):
            try:
                symbols |= {r[0] for r in (await session.execute(text(f"SELECT DISTINCT symbol FROM {table}"))).fetchall()}
            except Exception:
                await session.rollback()
    return symbols


async def get_json(client: httpx.AsyncClient, url: str, params: dict):
    """GET with patience for CoinGecko's free-tier rate limit (HTTP 429)."""
    for attempt in range(6):
        r = await client.get(url, params=params)
        if r.status_code != 429:
            r.raise_for_status()
            return r.json()
        wait = float(r.headers.get("Retry-After") or 15 * (attempt + 1))
        print(f"  rate limited by CoinGecko, waiting {wait:.0f}s...")
        await asyncio.sleep(wait)
    r.raise_for_status()


async def coingecko_index(client: httpx.AsyncClient) -> Dict[str, dict]:
    """Best-ranked coin per symbol among CoinGecko's top 1,250 by market cap."""
    best: Dict[str, dict] = {}
    for page in range(1, 6):
        for coin in await get_json(client, "https://api.coingecko.com/api/v3/coins/markets",
                                   {"vs_currency": "usd", "order": "market_cap_desc", "per_page": 250, "page": page}):
            sym = coin["symbol"].upper()
            if sym not in best:
                best[sym] = coin
        await asyncio.sleep(2.5)
    return best


async def coingecko_by_id(client: httpx.AsyncClient, ids) -> Dict[str, dict]:
    if not ids:
        return {}
    coins = await get_json(client, "https://api.coingecko.com/api/v3/coins/markets",
                           {"vs_currency": "usd", "ids": ",".join(ids), "per_page": 250})
    return {c["id"]: c for c in coins}


async def download(client: httpx.AsyncClient, url: str) -> Optional[tuple]:
    try:
        r = await client.get(url)
    except Exception:
        return None
    ctype = r.headers.get("content-type", "")
    if r.status_code != 200 or len(r.content) < 200 or not ctype.startswith("image/"):
        return None
    ext = {"image/png": "png", "image/svg+xml": "svg", "image/jpeg": "jpg", "image/webp": "webp"}.get(ctype.split(";")[0], "png")
    return r.content, ext


async def main(refresh: bool) -> None:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    manifest: Dict[str, dict] = json.loads(MANIFEST.read_text()) if MANIFEST.exists() and not refresh else {}
    bases = sorted({base_asset(s) for s in await dashboard_symbols()} - set(manifest))
    print(f"{len(manifest)} logos already present; fetching {len(bases)}.")
    if not bases:
        return

    async with httpx.AsyncClient(timeout=20, follow_redirects=True, headers={"User-Agent": "nexus-console-logo-fetch"}) as client:
        index = await coingecko_index(client)
        overrides = await coingecko_by_id(client, sorted({COINGECKO_ID_OVERRIDES[b] for b in bases if b in COINGECKO_ID_OVERRIDES}))
        missing = []
        for base in bases:
            coin = overrides.get(COINGECKO_ID_OVERRIDES.get(base, "")) or index.get(base)
            got, name, source = None, base, None
            if coin and coin.get("image"):
                got, name, source = await download(client, coin["image"]), coin["name"], f"coingecko:{coin['id']}"
            if not got:
                got, source = await download(client, f"https://assets.coincap.io/assets/icons/{base.lower()}@2x.png"), "coincap"
            if not got:
                missing.append(base)
                continue
            content, ext = got
            filename = f"{base.lower()}.{ext}"
            (OUT_DIR / filename).write_bytes(content)
            manifest[base] = {"file": filename, "name": name, "source": source}
            print(f"  {base:<10} {name:<28} {source}")

    MANIFEST.write_text(json.dumps(dict(sorted(manifest.items())), indent=1))
    print(f"Wrote {len(manifest)} logos to {OUT_DIR}. No logo found for: {', '.join(missing) or 'none'}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--refresh", action="store_true", help="re-download every logo")
    asyncio.run(main(parser.parse_args().refresh))
