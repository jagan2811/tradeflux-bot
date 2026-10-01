"""
The live test: how trades placed since a chosen start (with limit orders and
the exposure cap switched on) compare with the period before it and with the
backtest they're meant to reproduce.

Every trade opened in the period counts: closed ones at their booked result,
open ones as if closed at today's price. Closed trades alone flatter a
take-profit-only strategy -- nearly every closed trade is a winner while the
losers stay open (the week before this was built: +0.39% per closed trade,
with 50 open positions down $343). The backtest's expectancy counts its open
positions at their final mark the same way.

The headline is the average net result per trade as a % of the trade's size
(realized P&L less the entry fee -- exit fees are already in realized), so
it compares across account sizes; the backtest ran on $10,000. Its 95% range
is bootstrapped over whole days by entry day, as the backtester does (coins
move together, so single trades aren't independent).

Kept free of I/O so the numbers are unit-testable without a database.
"""
import random
import statistics
from collections import defaultdict
from typing import Dict, List, Optional, Sequence

TARGET_TRADES = 200


def trade_pct(t: Dict) -> Optional[float]:
    """A trade's net result as % of its size: booked if closed, as if
    closed at the mark if open (`unrealized`)."""
    notional = (t["size"] or 0.0) * (t["entry"] or 0.0)
    if notional <= 0:
        return None
    net = (t["realized_pnl"] or 0.0) - (t["entry_fee"] or 0.0) + (t.get("unrealized") or 0.0)
    return net / notional * 100.0


def day_bootstrap(values_by_day: Dict, n: int = 2000, seed: int = 0) -> Optional[List[float]]:
    """95% range of the pooled mean, resampling whole days."""
    days = [v for v in values_by_day.values() if v]
    if len(days) < 2:
        return None
    rng = random.Random(seed)
    sums = [sum(d) for d in days]
    counts = [len(d) for d in days]
    means = []
    for _ in range(n):
        picks = [rng.randrange(len(days)) for _ in days]
        means.append(sum(sums[i] for i in picks) / sum(counts[i] for i in picks))
    means.sort()
    return [means[int(0.025 * (n - 1))], means[int(0.975 * (n - 1))]]


def _mean(values) -> Optional[float]:
    values = [v for v in values if v is not None]
    return statistics.fmean(values) if values else None


def period_stats(trades: Sequence[Dict], close_all_days: int = 0, funding: float = 0.0) -> Dict:
    """
    trades: {closed (bool), size, entry, realized_pnl, entry_fee, exit_fees,
    unrealized (open trades; None when there's no price), opened_day,
    tp_filled (bool), entry_slippage_pct, tp_slippage_pct} -- slippage as a
    cost (positive = worse than the signal price / target), None if unknown.
    """
    priced = [t for t in trades if t["closed"] or t.get("unrealized") is not None]
    pcts = [(t, p) for t in priced if (p := trade_pct(t)) is not None]
    by_day = defaultdict(list)
    for t, p in pcts:
        by_day[t["opened_day"]].append(p)
    closed = [t for t in trades if t["closed"]]
    open_ = [t for t in priced if not t["closed"]]
    closed_notional = sum((t["size"] or 0.0) * (t["entry"] or 0.0) for t in closed)
    closed_fees = sum((t["entry_fee"] or 0.0) + (t["exit_fees"] or 0.0) for t in closed)
    closed_net = sum((t["realized_pnl"] or 0.0) - (t["entry_fee"] or 0.0) for t in closed)
    open_net = sum((t["realized_pnl"] or 0.0) - (t["entry_fee"] or 0.0) + t["unrealized"] for t in open_)
    return {
        "trades": len(trades),
        "closed_trades": len(closed),
        "open_trades": len(trades) - len(closed),
        "per_trade_pct": _mean(p for _, p in pcts),
        "per_trade_ci": day_bootstrap(by_day),
        "net": closed_net + open_net,
        "closed_net": closed_net,
        "open_net": open_net,
        "fees": sum((t["entry_fee"] or 0.0) + (t["exit_fees"] or 0.0) for t in trades),
        "funding": funding,
        "fees_pct": closed_fees / closed_notional * 100.0 if closed_notional else None,
        "tp_hit_pct": sum(1 for t in trades if t["tp_filled"]) / len(trades) * 100.0 if trades else None,
        "entry_slippage_pct": _mean(t["entry_slippage_pct"] for t in trades),
        "tp_slippage_pct": _mean(t["tp_slippage_pct"] for t in trades if t["tp_filled"]),
        "close_all_days": close_all_days,
    }


def backtest_stats(trades: Sequence[Dict], close_all_days: int, days: float) -> Dict:
    """The same figures from a stored backtest run's trades ({qty,
    entry_price, net_pnl (open ones marked at the end), entry_fee, exit_fee,
    exit_reason, entry_day})."""
    pcts, by_day = [], defaultdict(list)
    for t in trades:
        notional = t["qty"] * t["entry_price"]
        if notional > 0:
            p = t["net_pnl"] / notional * 100.0
            pcts.append(p)
            by_day[t["entry_day"]].append(p)
    closed = [t for t in trades if t["exit_reason"] != "open"]
    closed_notional = sum(t["qty"] * t["entry_price"] for t in closed)
    return {
        "trades": len(trades),
        "per_trade_pct": _mean(pcts),
        "per_trade_ci": day_bootstrap(by_day),
        "fees_pct": sum(t["entry_fee"] + t["exit_fee"] for t in closed) / closed_notional * 100.0 if closed_notional else None,
        "tp_hit_pct": sum(1 for t in trades if t["exit_reason"] == "take_profit") / len(trades) * 100.0 if trades else None,
        "close_all_days": close_all_days,
        "days": days,
    }


def verdict(test: Dict, backtest_pct: Optional[float], target: int = TARGET_TRADES) -> str:
    """too_early until `target` trades; then proven (whole 95% range above
    zero), behind (whole range below the backtest's figure) or on_track."""
    ci = test.get("per_trade_ci")
    if test["trades"] < target or ci is None:
        return "too_early"
    if ci[0] > 0:
        return "proven"
    if backtest_pct is not None and ci[1] < backtest_pct:
        return "behind"
    return "on_track"
