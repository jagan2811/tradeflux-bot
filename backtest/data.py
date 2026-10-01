"""
Candles and funding rates for the backtester: fetched from Binance's public
(unauthenticated) market-data endpoints into a local cache, or read from
data.binance.vision monthly files, then aligned onto one minute grid.

Cache layout (under data/, which git ignores):
    data/klines/<source>/<SYMBOL>.npz    open_time (ms), open, high, low, close, volume
    data/funding/<source>/<SYMBOL>.npz   time (ms), rate
    data/vision/klines/<SYMBOL>/*.zip    data.binance.vision monthly 1m kline files
    data/vision/fundingRate/<SYMBOL>/*.zip

`source` is "demo" (Binance's demo exchange, which the live bot trades on:
its prices and books are its own) or "mainnet" (the real market).
"""
import asyncio
import csv
import io
import time
import zipfile
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Sequence, Tuple

import httpx
import numpy as np
import pandas as pd

from core.logging import setup_logger

logger = setup_logger("BacktestData")

DATA_DIR = Path(__file__).resolve().parent.parent / "data"
MINUTE_MS = 60_000

BASE_URLS = {
    "demo": "https://demo-fapi.binance.com",
    "mainnet": "https://fapi.binance.com",
}

# /fapi/v1/klines at limit 1500 costs 10 request weight; Binance allows
# 2400 a minute. Fetch a few coins at a time and pause between pages.
_KLINE_PAGE = 1500
_CONCURRENCY = 4
_PAGE_PAUSE_SECONDS = 0.25


# --- Cache ----------------------------------------------------------------------------

def _kline_path(source: str, symbol: str) -> Path:
    return DATA_DIR / "klines" / source / f"{symbol}.npz"


def _funding_path(source: str, symbol: str) -> Path:
    return DATA_DIR / "funding" / source / f"{symbol}.npz"


def _index_path(source: str) -> Path:
    return DATA_DIR / "klines" / source / "index.json"


def load_index(source: str) -> Dict[str, Dict]:
    """{symbol: {"first": ms, "last": ms, "months": {"2025-09": candles}}} --
    what each cached file holds, readable without opening the files (a
    year of one coin is ~25 MB)."""
    import json
    path = _index_path(source)
    if not path.exists():
        return {}
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return {}


def _month_counts(open_times: np.ndarray) -> Dict[str, int]:
    months = open_times.astype("datetime64[ms]").astype("datetime64[M]")
    values, counts = np.unique(months, return_counts=True)
    return {str(v)[:7]: int(c) for v, c in zip(values, counts)}


def _write_index_entry(source: str, symbol: str, open_times: np.ndarray) -> Dict:
    import json
    index = load_index(source)
    entry = {"first": int(open_times[0]), "last": int(open_times[-1]), "months": _month_counts(open_times)} \
        if len(open_times) else {"first": None, "last": None, "months": {}}
    index[symbol] = entry
    path = _index_path(source)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(index), encoding="utf-8")
    return entry


def index_entry(source: str, symbol: str) -> Optional[Dict]:
    """The coin's index entry, building it from the file the first time."""
    entry = load_index(source).get(symbol)
    if entry is None:
        k = load_cached_klines(source, symbol)
        if k is None:
            return None
        entry = _write_index_entry(source, symbol, k["open_time"])
    return entry


def load_cached_klines(source: str, symbol: str) -> Optional[Dict[str, np.ndarray]]:
    path = _kline_path(source, symbol)
    if not path.exists():
        return None
    with np.load(path) as f:
        return {k: f[k] for k in f.files}


def save_klines(source: str, symbol: str, rows: Dict[str, np.ndarray]) -> None:
    """Merges `rows` into the cached file (newer rows win on the same minute)."""
    existing = load_cached_klines(source, symbol)
    if existing is not None:
        rows = {k: np.concatenate([existing[k], rows[k]]) for k in rows}
    order = np.argsort(rows["open_time"], kind="stable")
    times = rows["open_time"][order]
    # Keep the LAST occurrence of each minute.
    keep = np.ones(len(times), dtype=bool)
    keep[:-1] = times[1:] != times[:-1]
    path = _kline_path(source, symbol)
    path.parent.mkdir(parents=True, exist_ok=True)
    np.savez_compressed(path, **{k: v[order][keep] for k, v in rows.items()})
    _write_index_entry(source, symbol, times[keep])


def load_cached_funding(source: str, symbol: str) -> Optional[Dict[str, np.ndarray]]:
    path = _funding_path(source, symbol)
    if not path.exists():
        return None
    with np.load(path) as f:
        return {k: f[k] for k in f.files}


def save_funding(source: str, symbol: str, times: np.ndarray, rates: np.ndarray) -> None:
    existing = load_cached_funding(source, symbol)
    if existing is not None:
        times = np.concatenate([existing["time"], times])
        rates = np.concatenate([existing["rate"], rates])
    times, idx = np.unique(times, return_index=True)
    path = _funding_path(source, symbol)
    path.parent.mkdir(parents=True, exist_ok=True)
    np.savez_compressed(path, time=times, rate=rates[idx])


# --- Public endpoints -----------------------------------------------------------------

def _rows_to_arrays(rows: Sequence[Sequence]) -> Dict[str, np.ndarray]:
    a = np.array([[float(r[i]) for i in range(6)] for r in rows], dtype=np.float64).reshape(-1, 6)
    return {
        "open_time": a[:, 0].astype(np.int64),
        "open": a[:, 1], "high": a[:, 2], "low": a[:, 3], "close": a[:, 4], "volume": a[:, 5],
    }


async def _fetch_symbol_klines(client: httpx.AsyncClient, source: str, symbol: str, start_ms: int, end_ms: int) -> int:
    rows: List[list] = []
    cursor = start_ms
    while cursor < end_ms:
        response = await client.get(f"{BASE_URLS[source]}/fapi/v1/klines", params={
            "symbol": symbol, "interval": "1m", "startTime": cursor, "endTime": end_ms - 1, "limit": _KLINE_PAGE,
        })
        response.raise_for_status()
        page = response.json()
        if not page:
            break
        rows.extend(page)
        cursor = int(page[-1][0]) + MINUTE_MS
        await asyncio.sleep(_PAGE_PAUSE_SECONDS)
    # Binance returns the still-forming current candle last; keep closed ones only.
    now_ms = int(time.time() * 1000)
    rows = [r for r in rows if int(r[6]) < now_ms]
    if rows:
        save_klines(source, symbol, _rows_to_arrays(rows))
    return len(rows)


async def fetch_klines(symbols: Iterable[str], start_ms: int, end_ms: int, source: str = "demo") -> Dict[str, int]:
    """Fetches 1m candles for [start_ms, end_ms) into the cache; returns
    the candle count per symbol."""
    semaphore = asyncio.Semaphore(_CONCURRENCY)
    counts: Dict[str, int] = {}
    async with httpx.AsyncClient(timeout=30) as client:
        async def one(symbol):
            async with semaphore:
                try:
                    counts[symbol] = await _fetch_symbol_klines(client, source, symbol, start_ms, end_ms)
                except Exception as e:
                    logger.warning(f"Kline fetch for {symbol} failed: {e}")
                    counts[symbol] = 0
        await asyncio.gather(*(one(s) for s in symbols))
    return counts


async def fetch_funding(symbols: Iterable[str], start_ms: int, end_ms: int, source: str = "demo") -> Dict[str, int]:
    """Fetches funding-rate history for [start_ms, end_ms) into the cache."""
    base = BASE_URLS[source]
    semaphore = asyncio.Semaphore(_CONCURRENCY)
    counts: Dict[str, int] = {}
    async with httpx.AsyncClient(timeout=30) as client:
        async def one(symbol):
            async with semaphore:
                try:
                    response = await client.get(f"{base}/fapi/v1/fundingRate", params={
                        "symbol": symbol, "startTime": start_ms, "endTime": end_ms, "limit": 1000,
                    })
                    response.raise_for_status()
                    page = response.json()
                    if page:
                        save_funding(source, symbol,
                                     np.array([int(r["fundingTime"]) for r in page], dtype=np.int64),
                                     np.array([float(r["fundingRate"]) for r in page]))
                    counts[symbol] = len(page)
                except Exception as e:
                    logger.warning(f"Funding fetch for {symbol} failed: {e}")
                    counts[symbol] = 0
                await asyncio.sleep(_PAGE_PAUSE_SECONDS)
        await asyncio.gather(*(one(s) for s in symbols))
    return counts


# --- data.binance.vision files --------------------------------------------------------

VISION_BASE = "https://data.binance.vision/data/futures/um/monthly"


async def download_vision(symbols: Iterable[str], months: Sequence[str], root: Path = DATA_DIR / "vision") -> Dict[str, int]:
    """
    Downloads Binance's public monthly archives -- 1m klines and funding
    rates for each symbol and month ("2025-10") -- into `root`, checking
    each file against its published SHA-256. A month Binance has no file
    for (a coin listed later) is skipped. Returns files saved per kind.
    """
    import hashlib

    saved = {"klines": 0, "fundingRate": 0, "missing": 0}
    semaphore = asyncio.Semaphore(_CONCURRENCY)
    async with httpx.AsyncClient(timeout=120, follow_redirects=True) as client:
        async def one(symbol: str, month: str, kind: str):
            name = f"{symbol}-1m-{month}.zip" if kind == "klines" else f"{symbol}-fundingRate-{month}.zip"
            url = f"{VISION_BASE}/{kind}/{symbol}/1m/{name}" if kind == "klines" else f"{VISION_BASE}/{kind}/{symbol}/{name}"
            target = root / kind / symbol / name
            if target.exists():
                saved[kind] += 1
                return
            async with semaphore:
                response = await client.get(url)
                if response.status_code == 404:
                    saved["missing"] += 1
                    return
                response.raise_for_status()
                checksum = await client.get(url + ".CHECKSUM")
                if checksum.status_code == 200:
                    expected = checksum.text.split()[0]
                    if hashlib.sha256(response.content).hexdigest() != expected:
                        raise ValueError(f"{name}: checksum mismatch")
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_bytes(response.content)
                saved[kind] += 1

        await asyncio.gather(*(one(s, m, k) for s in symbols for m in months for k in ("klines", "fundingRate")))
    return saved


def _csv_rows(zip_path: Path) -> List[List[str]]:
    with zipfile.ZipFile(zip_path) as z:
        name = z.namelist()[0]
        with z.open(name) as f:
            rows = list(csv.reader(io.TextIOWrapper(f, encoding="utf-8")))
    # Newer files carry a header row; older ones don't.
    if rows and not rows[0][0].lstrip("-").isdigit():
        rows = rows[1:]
    return rows


def import_vision_klines(symbol: str, source: str = "mainnet", root: Path = DATA_DIR / "vision") -> int:
    """Reads every monthly 1m kline zip for `symbol` from data.binance.vision's
    layout under `root` into the cache. Returns the candle count."""
    files = sorted((root / "klines" / symbol).glob("*.zip"))
    rows = [r for path in files for r in _csv_rows(path)]
    if rows:
        save_klines(source, symbol, _rows_to_arrays(rows))
    return len(rows)


def import_vision_funding(symbol: str, source: str = "mainnet", root: Path = DATA_DIR / "vision") -> int:
    """Reads monthly fundingRate zips (calc_time, funding_interval_hours,
    last_funding_rate) for `symbol` into the cache."""
    files = sorted((root / "fundingRate" / symbol).glob("*.zip"))
    rows = [r for path in files for r in _csv_rows(path)]
    if rows:
        save_funding(source, symbol, np.array([int(r[0]) for r in rows], dtype=np.int64),
                     np.array([float(r[2]) for r in rows]))
    return len(rows)


# --- Minute grid ----------------------------------------------------------------------

@dataclass
class MinuteGrid:
    """Every symbol's candles on one grid: row i is the minute opening at
    open_times[i]; a coin with no candle that minute holds NaN."""
    symbols: List[str]
    open_times: np.ndarray            # int64 ms, shape (T,)
    open: Optional[np.ndarray]        # float64, shape (T, S); None when not loaded
    high: np.ndarray
    low: np.ndarray
    close: np.ndarray
    funding: Dict[str, Tuple[np.ndarray, np.ndarray]]    # symbol -> (times ms, rates)
    volume: Optional[np.ndarray] = None
    reference: Optional["ReferenceData"] = None       # BTC, for the correlated-exposure rules

    @property
    def close_times(self) -> np.ndarray:
        """When each minute's candle closes -- when live evaluates it."""
        return self.open_times + MINUTE_MS - 1


HOUR_MS = 3_600_000


@dataclass
class ReferenceData:
    """The market reference (BTC) next to a grid: its minute closes on the
    grid's rows, and every coin's and its own hourly closes from
    `lookback_hours` before the grid starts, for measuring betas."""
    symbol: str
    close: np.ndarray                 # (T,) the reference's minute closes on the grid
    hour_close_times: np.ndarray      # (H,) ms each hour closes
    hourly: np.ndarray                # (H, S) coins' last close in each hour
    hourly_reference: np.ndarray      # (H,)


def _hourly_closes(k: Dict[str, np.ndarray], start_ms: int, hours: int) -> np.ndarray:
    out = np.full(hours, np.nan)
    bucket = (k["open_time"] - start_ms) // HOUR_MS
    inside = (bucket >= 0) & (bucket < hours)
    b, c = bucket[inside], k["close"][inside]
    if len(b):
        last = np.r_[b[1:] != b[:-1], True]          # klines are sorted: the hour's last candle
        out[b[last]] = c[last]
    return out


def build_reference(klines: Dict[str, Dict[str, np.ndarray]], reference: Dict[str, np.ndarray], symbol: str,
                    grid: MinuteGrid, lookback_hours: int) -> ReferenceData:
    start = int(grid.open_times[0]) if len(grid.open_times) else 0
    start -= start % HOUR_MS
    start -= lookback_hours * HOUR_MS
    end = int(grid.open_times[-1]) + MINUTE_MS if len(grid.open_times) else start
    hours = max(0, -(-(end - start) // HOUR_MS))
    hourly = np.column_stack([_hourly_closes(klines[s], start, hours) for s in grid.symbols])         if grid.symbols else np.empty((hours, 0))
    close = np.full(len(grid.open_times), np.nan)
    idx = (reference["open_time"] - int(grid.open_times[0])) // MINUTE_MS if len(grid.open_times) else np.array([], dtype=np.int64)
    inside = (idx >= 0) & (idx < len(close))
    close[idx[inside]] = reference["close"][inside]
    return ReferenceData(symbol, close, start + np.arange(hours, dtype=np.int64) * HOUR_MS + HOUR_MS - 1,
                         hourly, _hourly_closes(reference, start, hours))


def build_grid(klines: Dict[str, Dict[str, np.ndarray]], start_ms: int, end_ms: int,
               funding: Optional[Dict[str, Tuple[np.ndarray, np.ndarray]]] = None, full: bool = True) -> MinuteGrid:
    """`full` also loads opens and volumes -- needed to feed a strategy's own
    code, not by Goal Hunter's fast path (skipping them saves ~840 MB a year)."""
    symbols = sorted(klines)
    start_ms -= start_ms % MINUTE_MS
    open_times = np.arange(start_ms, end_ms, MINUTE_MS, dtype=np.int64)
    shape = (len(open_times), len(symbols))
    fields = ("open", "high", "low", "close", "volume") if full else ("high", "low", "close")
    arrays = {k: np.full(shape, np.nan) for k in fields}
    for j, symbol in enumerate(symbols):
        k = klines[symbol]
        idx = (k["open_time"] - start_ms) // MINUTE_MS
        inside = (idx >= 0) & (idx < len(open_times)) & (k["open_time"] % MINUTE_MS == 0)
        for field in arrays:
            if field in k:
                arrays[field][idx[inside], j] = k[field][inside]
    return MinuteGrid(symbols, open_times, arrays.get("open"), arrays["high"], arrays["low"], arrays["close"],
                      funding or {}, arrays.get("volume"))


def grid_from_cache(symbols: Iterable[str], start_ms: int, end_ms: int, source: str,
                    history_minutes: int = 0, full: bool = False, reference_symbol: Optional[str] = None,
                    lookback_hours: int = 0) -> MinuteGrid:
    """A grid from cached candles and funding, starting `history_minutes`
    early so the strategy is warmed up by `start_ms` (live warms up the same
    way from recent candles). `reference_symbol` (BTC) also attaches its
    closes and `lookback_hours` of hourly history for the correlated-exposure
    rules; the grid is unchanged without it."""
    klines, funding = {}, {}
    for symbol in symbols:
        k = load_cached_klines(source, symbol)
        if k is not None and len(k["open_time"]):
            klines[symbol] = k
        f = load_cached_funding(source, symbol)
        if f is not None:
            funding[symbol] = (f["time"], f["rate"])
    grid = build_grid(klines, start_ms - history_minutes * MINUTE_MS, end_ms, funding, full=full)
    if reference_symbol is not None:
        ref = klines.get(reference_symbol) or load_cached_klines(source, reference_symbol)
        if ref is None or not len(ref["open_time"]):
            raise ValueError(f"No {reference_symbol} candles for the correlated-exposure rules. Download its history first.")
        grid.reference = build_reference(klines, ref, reference_symbol, grid, lookback_hours)
    return grid


# --- Strategy timeframes -----------------------------------------------------------------

TIMEFRAMES = {"1m": 1, "3m": 3, "5m": 5, "15m": 15, "30m": 30, "1h": 60, "4h": 240, "1d": 1440}


@dataclass
class BarView:
    """The candles a strategy sees at its timeframe. Bar b closes on the
    1-minute row rows[b]; the simulator still checks exits every minute."""
    interval: str
    rows: np.ndarray                  # 1m row index each bar closes on
    open: Optional[np.ndarray]        # (bars, S)
    high: np.ndarray
    low: np.ndarray
    close: np.ndarray
    volume: Optional[np.ndarray]
    close_ms: np.ndarray

    @property
    def close_datetimes(self) -> List:
        if not hasattr(self, "_dts"):
            from datetime import datetime, timezone
            self._dts = [datetime.fromtimestamp(int(ms) / 1000, tz=timezone.utc).replace(tzinfo=None) for ms in self.close_ms]
        return self._dts


def resample(grid: MinuteGrid, interval: str = "1m") -> BarView:
    """Candles at `interval`, aligned to UTC boundaries as Binance's are
    (a 1h bar covers :00-:59). A bucket only partly inside the grid is
    dropped; minutes with no candle are skipped (high/low/volume over the
    rest, open first and close last of those present)."""
    minutes = TIMEFRAMES[interval]
    if minutes == 1:
        rows = np.arange(len(grid.open_times))
        return BarView(interval, rows, grid.open, grid.high, grid.low, grid.close, grid.volume, grid.close_times)
    span = minutes * MINUTE_MS
    bucket = grid.open_times // span
    closing = np.nonzero((grid.open_times + MINUTE_MS) % span == 0)[0]
    complete = closing[grid.open_times[closing] - (minutes - 1) * MINUTE_MS >= grid.open_times[0]]
    keep_buckets = bucket[complete]

    def agg(a, how):
        if a is None:
            return None
        g = pd.DataFrame(a).groupby(bucket)
        return getattr(g, how)(min_count=1).loc[keep_buckets].to_numpy() if how == "sum" \
            else getattr(g, how)().loc[keep_buckets].to_numpy()

    return BarView(
        interval, complete, agg(grid.open, "first"), agg(grid.high, "max"), agg(grid.low, "min"),
        agg(grid.close, "last"), agg(grid.volume, "sum"), grid.close_times[complete],
    )


def availability(symbols: Iterable[str], start_ms: int, end_ms: int, source: str = "mainnet") -> List[Dict]:
    """Per coin: how much of [start_ms, end_ms) the cache covers, and which
    calendar months have no candles at all (candidates to download)."""
    from datetime import datetime, timezone
    months = []
    d = datetime.fromtimestamp(start_ms / 1000, tz=timezone.utc).replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    while int(d.timestamp() * 1000) < end_ms:
        nxt = d.replace(year=d.year + (d.month == 12), month=d.month % 12 + 1)
        months.append((d.strftime("%Y-%m"), int(d.timestamp() * 1000), int(nxt.timestamp() * 1000)))
        d = nxt
    expected = max(1, (end_ms - start_ms) // MINUTE_MS)
    out = []
    for symbol in symbols:
        entry = index_entry(source, symbol) or {"first": None, "last": None, "months": {}}
        counts = entry["months"]
        # Candles inside the period: each month's count, prorated over the
        # part of that month the data actually spans (first to last candle).
        inside = 0.0
        if entry["first"] is not None:
            first, last = entry["first"], entry["last"] + MINUTE_MS
            for m, a, b in months:
                span_a, span_b = max(a, first), min(b, last)
                if span_b <= span_a or not counts.get(m):
                    continue
                overlap = max(0, min(span_b, end_ms) - max(span_a, start_ms)) / (span_b - span_a)
                inside += counts[m] * overlap
        out.append({
            "symbol": symbol,
            "coverage": min(1.0, inside / expected),
            "first": entry["first"],
            "last": entry["last"],
            "missing_months": [m for m, a, b in months if not counts.get(m)],
        })
    return out
