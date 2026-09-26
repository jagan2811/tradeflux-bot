import bisect
import math
import statistics
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Sequence, Tuple

# Ratios built from daily returns (volatility, Sharpe, beta, alpha, tracking
# error) are noise below this many returns -- reported as None instead.
MIN_RETURNS_FOR_RATIOS = 14
# Annualising less than a month of history turns a small gain into an
# absurd figure (a 0.2% day compounds to ~100% a year) -- None below this.
MIN_DAYS_FOR_CAGR = 30
DAYS_PER_YEAR = 365  # crypto trades every day, so no 252-day convention
GROWTH_BASE = 10_000.0
# The "crypto index" benchmark: a buy-and-hold 60% BTC / 40% ETH basket.
INDEX_WEIGHTS = (0.6, 0.4)


_EPOCH = datetime(1970, 1, 1)


def build_daily_series(
    start_time: datetime,
    start_value: float,
    end_time: datetime,
    end_value: float,
    events: Sequence[Tuple[datetime, float]],
    step: timedelta = timedelta(days=1),
) -> List[Tuple[datetime, float]]:
    """
    Account value at start_time, at every `step` boundary (UTC midnight by
    default) in between, and at end_time. Each point is start_value plus
    every P/L event (realized P/L, fees, funding) strictly before it; the
    final point is end_value as given, which is where unrealized P/L on
    still-open positions comes in -- historical points don't mark open
    positions to market.
    """
    events = sorted(e for e in events if start_time <= e[0] < end_time)
    points = [(start_time, start_value)]
    boundary = _EPOCH + ((start_time - _EPOCH) // step) * step + step
    running, i = start_value, 0
    while boundary < end_time:
        while i < len(events) and events[i][0] < boundary:
            running += events[i][1]
            i += 1
        points.append((boundary, running))
        boundary += step
    points.append((end_time, end_value))
    return points


def mark_to_market(
    points: List[Tuple[datetime, float]],
    positions: Sequence[Dict],
    closes_by_symbol: Dict[str, Sequence[Tuple[datetime, float]]],
) -> List[Tuple[datetime, float]]:
    """
    Adds each historical point's unrealized P/L -- every position open at
    that moment, valued at the last close at or before it -- so the curve
    doesn't jump when the final point (which already includes live
    unrealized P/L) arrives. The last point is returned unchanged.
    Each position dict needs symbol, side, size, entry, opened_at, closed_at
    (None while still open). A symbol with no price history is skipped.
    """
    marked = []
    for t, value in points[:-1]:
        unrealized = 0.0
        for p in positions:
            if p["opened_at"] > t or (p["closed_at"] is not None and p["closed_at"] <= t):
                continue
            price = price_at(closes_by_symbol.get(p["symbol"], ()), t)
            if price is None:
                continue
            direction = 1.0 if p["side"] == "LONG" else -1.0
            unrealized += direction * (price - p["entry"]) * p["size"]
        marked.append((t, value + unrealized))
    return marked + points[-1:]


def ledger_value_at(
    ts: datetime,
    initial_balance: float,
    events: Sequence[Tuple[datetime, float]],
    positions: Sequence[Dict],
    prices: Dict[str, float],
) -> float:
    """
    What the ledger was worth at `ts`: the starting balance, every P/L event
    (realized P/L, entry fees, funding) strictly before it, and unrealized
    P/L on each position open at that moment valued at `prices[symbol]`
    (its price then). A position with no known price counts as flat --
    the same rule mark_to_market uses.
    """
    value = initial_balance + sum(delta for t, delta in events if t < ts)
    for p in positions:
        if p["opened_at"] > ts or (p["closed_at"] is not None and p["closed_at"] <= ts):
            continue
        price = prices.get(p["symbol"])
        if price is None:
            continue
        direction = 1.0 if p["side"] == "LONG" else -1.0
        value += direction * (price - p["entry"]) * p["size"]
    return value


def price_at(prices: Sequence[Tuple[datetime, float]], ts: datetime) -> Optional[float]:
    """Last price at or before ts (carried forward across candle gaps), or the
    first one after it if the series starts later."""
    if not prices:
        return None
    idx = bisect.bisect_right([p[0] for p in prices], ts) - 1
    return prices[idx][1] if idx >= 0 else prices[0][1]


def _returns(values: Sequence[float]) -> List[float]:
    return [(b / a - 1.0) if a else 0.0 for a, b in zip(values, values[1:])]


def _max_drawdown_pct(values: Sequence[float]) -> float:
    peak, worst = values[0], 0.0
    for v in values:
        peak = max(peak, v)
        if peak > 0:
            worst = min(worst, v / peak - 1.0)
    return worst * 100.0


def _annualise(total_return_pct: float, days: float) -> Optional[float]:
    if days < MIN_DAYS_FOR_CAGR:
        return None
    return ((1.0 + total_return_pct / 100.0) ** (DAYS_PER_YEAR / days) - 1.0) * 100.0


def _monthly_returns(times: Sequence[datetime], values: Sequence[float]) -> List[Dict]:
    """Month-over-month % change of the last value in each calendar month
    (the first month measures from the series' own start)."""
    month_end: Dict[Tuple[int, int], float] = {}
    for t, v in zip(times, values):
        month_end[(t.year, t.month)] = v
    months, prev = [], values[0]
    for (y, m) in sorted(month_end):
        v = month_end[(y, m)]
        months.append({"year": y, "month": m, "return_pct": (v / prev - 1.0) * 100.0 if prev else 0.0})
        prev = v
    return months


def compute_portfolio_analytics(
    points: Sequence[Tuple[datetime, float]],
    btc_prices: Sequence[Tuple[datetime, float]],
    eth_prices: Sequence[Tuple[datetime, float]],
    fees: float,
    funding: float,
) -> Dict:
    """
    Portfolio vs Bitcoin and a 60/40 BTC/ETH index over the span of
    `points` (from build_daily_series). `fees` is commission paid (a
    positive number) and `funding` is net funding income (negative when
    paid), both within the same span -- used for return attribution.

    Kept free of I/O so every figure is unit-testable without a database.
    """
    times = [p[0] for p in points]
    port = [p[1] for p in points]
    start_value, end_value = port[0], port[-1]
    days = (times[-1] - times[0]).total_seconds() / 86400.0

    btc = [price_at(btc_prices, t) for t in times]
    eth = [price_at(eth_prices, t) for t in times]
    has_btc = all(v for v in btc)
    has_index = has_btc and all(v for v in eth)

    growth = []
    for i, t in enumerate(times):
        growth.append({
            "time": t.isoformat() + "Z",
            "portfolio": GROWTH_BASE * port[i] / start_value if start_value else None,
            "bitcoin": GROWTH_BASE * btc[i] / btc[0] if has_btc else None,
            "index": GROWTH_BASE * (INDEX_WEIGHTS[0] * btc[i] / btc[0] + INDEX_WEIGHTS[1] * eth[i] / eth[0]) if has_index else None,
        })

    total_pct = (end_value / start_value - 1.0) * 100.0 if start_value else 0.0
    btc_total_pct = (btc[-1] / btc[0] - 1.0) * 100.0 if has_btc else None
    index_total_pct = (growth[-1]["index"] / GROWTH_BASE - 1.0) * 100.0 if has_index else None

    port_rets = _returns(port)
    btc_rets = _returns(btc) if has_btc else []
    enough = len(port_rets) >= MIN_RETURNS_FOR_RATIOS
    ann = math.sqrt(DAYS_PER_YEAR)

    def vol(rets):
        return statistics.stdev(rets) * ann * 100.0 if enough else None

    def sharpe(rets):
        if not enough:
            return None
        sd = statistics.stdev(rets)
        return statistics.fmean(rets) / sd * ann if sd else None

    beta = None
    if enough and has_btc:
        var_b = statistics.variance(btc_rets)
        if var_b:
            mp, mb = statistics.fmean(port_rets), statistics.fmean(btc_rets)
            cov = sum((p - mp) * (b - mb) for p, b in zip(port_rets, btc_rets)) / (len(port_rets) - 1)
            beta = cov / var_b
    alpha = (total_pct - beta * btc_total_pct) if beta is not None else None
    tracking_error = (statistics.stdev([p - b for p, b in zip(port_rets, btc_rets)]) * ann * 100.0) if enough and has_btc else None

    def positive_share(rets):
        return (sum(1 for r in rets if r > 0) / len(rets) * 100.0) if rets else None

    portfolio_stats = {
        "total_return_pct": total_pct,
        "annualised_pct": _annualise(total_pct, days),
        "volatility_pct": vol(port_rets),
        "max_drawdown_pct": _max_drawdown_pct(port),
        "sharpe": sharpe(port_rets),
        "positive_days_pct": positive_share(port_rets),
    }
    btc_stats = {
        "total_return_pct": btc_total_pct,
        "annualised_pct": _annualise(btc_total_pct, days) if has_btc else None,
        "volatility_pct": vol(btc_rets) if has_btc else None,
        "max_drawdown_pct": _max_drawdown_pct(btc) if has_btc else None,
        "sharpe": sharpe(btc_rets) if has_btc else None,
        "positive_days_pct": positive_share(btc_rets) if has_btc else None,
    }

    months = _monthly_returns(times, port)
    years: Dict[int, List[float]] = {}
    for m in months:
        years.setdefault(m["year"], []).append(m["return_pct"])
    month_values = [m["return_pct"] for m in months]
    monthly = {
        "months": months,
        "years": [
            {
                "year": y,
                "return_pct": (math.prod(1 + r / 100.0 for r in rs) - 1.0) * 100.0,
                "months": len(rs),
                "up": sum(1 for r in rs if r > 0),
            }
            for y, rs in sorted(years.items())
        ],
        "best": max(months, key=lambda m: m["return_pct"]) if months else None,
        "worst": min(months, key=lambda m: m["return_pct"]) if len(months) > 1 else None,
        "positive_months": sum(1 for r in month_values if r > 0),
        "total_months": len(months),
        "avg_pct": statistics.fmean(month_values) if month_values else None,
        "median_pct": statistics.median(month_values) if month_values else None,
    }

    # Costs as a share of starting value: commission always reduces return,
    # funding can go either way. What's left of the total after removing
    # costs splits into what BTC exposure explains (beta x BTC's move) and
    # what's left over (selection) -- which needs beta, so enough history.
    costs_pct = (-fees + funding) / start_value * 100.0 if start_value else 0.0
    gross_pct = total_pct - costs_pct
    market_pct = beta * btc_total_pct if beta is not None else None
    attribution = {
        "selection_pct": gross_pct - market_pct if market_pct is not None else None,
        "market_pct": market_pct,
        "costs_pct": costs_pct,
        "gross_pct": gross_pct,
        "total_pct": total_pct,
        "fees": fees,
        "funding": funding,
    }

    return {
        "span": {
            "start": times[0].isoformat() + "Z",
            "end": times[-1].isoformat() + "Z",
            "days": days,
            "daily_returns": len(port_rets),
            "min_returns_for_ratios": MIN_RETURNS_FOR_RATIOS,
            "min_days_for_cagr": MIN_DAYS_FOR_CAGR,
        },
        "values": {
            "start": start_value,
            "end": end_value,
            "growth_portfolio": growth[-1]["portfolio"],
            "growth_bitcoin": growth[-1]["bitcoin"],
            "growth_index": growth[-1]["index"],
        },
        "growth": growth,
        "portfolio": portfolio_stats,
        "bitcoin": btc_stats,
        "index_total_return_pct": index_total_pct,
        "beta": beta,
        "alpha_pct": alpha,
        "tracking_error_pct": tracking_error,
        "monthly": monthly,
        "attribution": attribution,
    }
