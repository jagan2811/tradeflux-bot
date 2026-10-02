"""
Pure position rules shared by the live engine and the backtester: how big
an entry is under dynamic sizing, where its take-profit and stop-loss go,
and how a trailing stop ratchets. No I/O, so the backtester reuses the
exact live arithmetic without importing the engine or a broker.
"""
from typing import Optional, Tuple

from core.config.settings import ROUND_TRIP_TAKER_FEE_PCT

# Every strategy's own process_candle computes trade_capital as this same
# fixed fraction of investment_amount (see e.g.
# strategies/goal_hunter_strategy.py) -- compute_dynamic_investment_amount
# below derives investment_amount FROM a target notional, so it has to
# divide back out by the identical fraction every strategy multiplies by,
# or the actual position size wouldn't match the margin budget it's
# supposed to enforce.
STRATEGY_CAPITAL_ENVELOPE_PCT = 0.20


def compute_dynamic_investment_amount(
    leverage: float,
    max_concurrent_positions: int,
    max_aggregate_notional_pct: float,
    equity_baseline: float,
) -> float:
    """
    Pure sizing formula behind the Risk tab's "Dynamic Position Sizing"
    toggle (see /api/settings/dynamic-sizing's docstring): splits the
    SAME aggregate margin budget Max Margin Utilization already enforces
    evenly across every concurrent-trade slot, then scales that one
    bot's slot up by its own leverage into a notional, and finally back
    into the investment_amount that would make STRATEGY_CAPITAL_ENVELOPE_PCT
    of it equal that notional -- so a strategy's own unmodified
    trade_capital = investment_amount * 0.20 lands exactly on the
    intended per-slot notional.
    """
    margin_per_slot = (max_aggregate_notional_pct * equity_baseline) / max(1, max_concurrent_positions)
    notional_per_slot = margin_per_slot * leverage
    return notional_per_slot / STRATEGY_CAPITAL_ENVELOPE_PCT


def compute_exit_levels(
    entry: float,
    is_long: bool,
    config: dict,
    override_tp: Optional[float] = None,
    override_sl: Optional[float] = None,
    signal_price: Optional[float] = None,
    recompute_exits_after_fill: bool = False,
) -> Tuple[float, Optional[float]]:
    """
    (take_profit_price, stop_loss_price) for a position just opened at
    `entry` -- stop_loss_price None when the bot runs without a stop.

    Most strategies leave override_tp/override_sl unset and get levels from
    the bot's stop_loss_pct/take_profit_pct config; a strategy that needs an
    exact price (e.g. the grid strategy's next grid line) dictates both. With
    recompute_exits_after_fill the overrides are a PERCENTAGE move off
    signal_price, re-anchored on the real entry -- otherwise a slippage gap
    between signal and fill can leave the take-profit on the wrong side of
    the entry (confirmed live: a 4.1% gap turned a sized-to-win trade into an
    instant $22.55 loss).

    stop_loss_enabled=False (Create Bot's "Stop loss" toggle) means no stop
    at all, whether the level would have come from the config or the
    strategy: the toggle's promise is "no stop-loss protection".
    """
    stop_loss_enabled = bool(config.get("stop_loss_enabled", True))

    if override_tp is not None and override_sl is not None:
        if recompute_exits_after_fill and signal_price and signal_price > 0 and entry > 0:
            # The same percentage move, on the real entry. Works for long
            # and short alike: a move below signal_price stays below entry.
            tp_pct = override_tp / signal_price - 1.0
            sl_pct = 1.0 - override_sl / signal_price
            take_profit_price = entry * (1 + tp_pct)
            stop_loss_price = (entry * (1 - sl_pct)) if stop_loss_enabled else None
        else:
            take_profit_price = override_tp
            stop_loss_price = override_sl if stop_loss_enabled else None
        return take_profit_price, stop_loss_price

    sl_pct = float(config.get("stop_loss_pct") or 5.0) / 100.0
    tp_pct = float(config.get("take_profit_pct") or 10.0) / 100.0
    if is_long:
        return entry * (1 + tp_pct), (entry * (1 - sl_pct)) if stop_loss_enabled else None
    return entry * (1 - tp_pct), (entry * (1 + sl_pct)) if stop_loss_enabled else None


def max_quantity_for_risk(
    price: float, stop_price: Optional[float], equity: float, max_risk_pct: float,
) -> Optional[float]:
    """
    The largest quantity that loses at most max_risk_pct of `equity` if the
    stop at `stop_price` is hit: the price move to the stop plus the
    round-trip taker fee, per unit. None without a stop -- there's no loss to
    measure (such a bot is bounded by the notional caps only). Slippage past
    the stop isn't included: a stop is not a guaranteed exit price.
    """
    if stop_price is None or price <= 0 or equity <= 0:
        return None
    loss_per_unit = abs(price - stop_price) + price * ROUND_TRIP_TAKER_FEE_PCT / 100.0
    return equity * max_risk_pct / loss_per_unit


def exit_price_problem(leg: str, is_long: bool, new_price: float, current_price: Optional[float]) -> Optional[str]:
    """
    Why `new_price` can't be a position's new take-profit ("TP") or
    stop-loss ("SL") right now, or None if it can (or the current price
    isn't known -- callers decide what that means).

    A take-profit belongs on the profit side of the current price and a
    stop-loss on the loss side: at or past the price, the order executes at
    once and closes the position. Binance refuses a crossed STOP_MARKET/
    TAKE_PROFIT_MARKET trigger itself (-2021), but a limit take-profit has no
    trigger to refuse -- a long's sell limit typed below the market simply
    fills, so a typo closed the position instead of moving its target.
    """
    if current_price is None or current_price <= 0:
        return None
    above = (leg == "TP") == is_long   # a long's take-profit and a short's stop-loss sit above the price
    if (new_price > current_price) if above else (new_price < current_price):
        return None
    what = "take-profit" if leg == "TP" else "stop-loss"
    return (
        f"For a {'long' if is_long else 'short'}, the {what} must be {'above' if above else 'below'} "
        f"the current price ({current_price:.10g}). {new_price:.10g} would close the position right away."
    )


def compute_trailing_stop_update(
    is_long: bool,
    entry_price: float,
    current_price: float,
    current_stop_loss_price: Optional[float],
    activation_pct: float,
    distance_pct: float,
) -> Optional[float]:
    """
    Trailing-stop ratchet: the new stop_loss_price to apply, or None if
    nothing should change.

    No separate "armed" flag or high-water mark is needed: the position's
    own current stop is the ratchet baseline (never returning a candidate
    that isn't strictly more protective), so the stop itself is the
    accumulated state, and naturally restart-safe.

    Two invariants:
      1. Only engages once price has moved at least activation_pct in the
         position's favor -- a small move right after entry must never
         tighten the stop before the trade has proven itself.
      2. Only ever tightens -- for a long the new trigger must be HIGHER
         than the current one; for a short, LOWER.
    """
    if current_stop_loss_price is None or entry_price <= 0 or current_price <= 0:
        return None

    if is_long:
        move_pct = (current_price - entry_price) / entry_price * 100.0
        if move_pct < activation_pct:
            return None
        candidate = current_price * (1 - distance_pct / 100.0)
        if candidate <= current_stop_loss_price:
            return None
        return candidate

    move_pct = (entry_price - current_price) / entry_price * 100.0
    if move_pct < activation_pct:
        return None
    candidate = current_price * (1 + distance_pct / 100.0)
    if candidate >= current_stop_loss_price:
        return None
    return candidate
