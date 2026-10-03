"""
The drawdown-from-peak limit (#8 in SAFETY_AUDIT_2026-10-02_REVISED.md). The
daily loss limit starts over at 00:00 UTC, so losing days compounded with
nothing to stop them. The account's equity peak is tracked across days; once
equity falls the limit below it -- set on the Risk tab, else .env's
MAX_DRAWDOWN_FROM_PEAK_PCT -- new entries are
blocked -- open positions keep their take-profits and stop-losses -- until the
limit is reset from the Risk tab, which starts the peak over from current
equity.

Shared state (the monitor raises the peak and sets the flag; the engine
refuses entries on it; the API shows and resets it):
  system_settings equity_peak / equity_peak_at (epoch seconds)
  system_settings max_drawdown_from_peak_pct (the Risk tab's limit, a fraction)
  system_flags    peak_drawdown_breached
  system_settings peak_drawdown_breached_at (epoch seconds)
"""
import time
from typing import Optional

from sqlalchemy import text

from core.config.settings import settings
from risk.limits import ENV_LIMIT_BOUNDS

PEAK_KEY = "equity_peak"
PEAK_AT_KEY = "equity_peak_at"
BREACHED_FLAG = "peak_drawdown_breached"
BREACHED_AT_KEY = "peak_drawdown_breached_at"
LIMIT_KEY = "max_drawdown_from_peak_pct"
# The same range .env's MAX_DRAWDOWN_FROM_PEAK_PCT must be in to start.
LIMIT_MIN, LIMIT_MAX, _ = ENV_LIMIT_BOUNDS["MAX_DRAWDOWN_FROM_PEAK_PCT"]


def effective_limit(saved) -> float:
    """The limit in force: the Risk tab's when set and in range, otherwise
    .env's (itself checked at startup) -- a value edited into the DB by hand
    outside the range never loosens or disables the limit."""
    try:
        value = float(saved) if saved is not None else None
    except (TypeError, ValueError):
        value = None
    if value is not None and LIMIT_MIN <= value <= LIMIT_MAX:       # also false for NaN
        return value
    return settings.MAX_DRAWDOWN_FROM_PEAK_PCT


def drawdown_from_peak(peak: Optional[float], equity: float) -> float:
    """How far `equity` is below `peak`, as a fraction (0 at or above it)."""
    if not peak or peak <= 0:
        return 0.0
    return max(0.0, (peak - equity) / peak)


def breaches(peak: Optional[float], equity: float, limit: float) -> bool:
    return drawdown_from_peak(peak, equity) >= limit


async def _set_setting(session, key: str, value: float) -> None:
    await session.execute(text("""
        INSERT INTO system_settings (key, value) VALUES (:key, :value)
        ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value
    """), {"key": key, "value": value})


async def raise_peak(session, equity: float) -> float:
    """Records `equity` as the new peak if it's higher (or there's none yet);
    returns the peak. Commits."""
    peak = (await session.execute(text("""
        INSERT INTO system_settings (key, value) VALUES (:key, :equity)
        ON CONFLICT (key) DO UPDATE SET value = GREATEST(system_settings.value, EXCLUDED.value)
        RETURNING value
    """), {"key": PEAK_KEY, "equity": equity})).scalar()
    if peak == equity:
        await _set_setting(session, PEAK_AT_KEY, time.time())
    await session.commit()
    return peak


async def read_state(session) -> dict:
    """{peak, peak_at, breached, breached_at, limit, limit_saved} -- times as
    epoch seconds; peak None until first recorded; limit the one in force
    (effective_limit), limit_saved the Risk tab's raw value or None."""
    settings_ = dict((await session.execute(text(
        "SELECT key, value FROM system_settings WHERE key IN (:a, :b, :c, :d)"
    ), {"a": PEAK_KEY, "b": PEAK_AT_KEY, "c": BREACHED_AT_KEY, "d": LIMIT_KEY})).fetchall())
    breached = (await session.execute(text(
        "SELECT value FROM system_flags WHERE key = :key"
    ), {"key": BREACHED_FLAG})).scalar()
    return {
        "peak": settings_.get(PEAK_KEY),
        "peak_at": settings_.get(PEAK_AT_KEY),
        "breached": bool(breached),
        "breached_at": settings_.get(BREACHED_AT_KEY),
        "limit": effective_limit(settings_.get(LIMIT_KEY)),
        "limit_saved": settings_.get(LIMIT_KEY),
    }


async def set_limit(session, limit: float) -> None:
    """Saves the Risk tab's limit. Doesn't lift a block already on -- that
    stays a deliberate reset. Commits."""
    if not LIMIT_MIN <= limit <= LIMIT_MAX:
        raise ValueError(f"The drawdown limit must be {LIMIT_MIN:.0%}-{LIMIT_MAX:.0%}.")
    await _set_setting(session, LIMIT_KEY, float(limit))
    await session.commit()


async def mark_breached(session) -> None:
    await session.execute(text("""
        INSERT INTO system_flags (key, value) VALUES (:key, TRUE)
        ON CONFLICT (key) DO UPDATE SET value = TRUE
    """), {"key": BREACHED_FLAG})
    await _set_setting(session, BREACHED_AT_KEY, time.time())
    await session.commit()


async def reset(session, equity: float) -> None:
    """Clears the block and starts the peak over from `equity`. Commits."""
    await session.execute(text("""
        INSERT INTO system_flags (key, value) VALUES (:key, FALSE)
        ON CONFLICT (key) DO UPDATE SET value = FALSE
    """), {"key": BREACHED_FLAG})
    await session.execute(text("DELETE FROM system_settings WHERE key = :key"), {"key": BREACHED_AT_KEY})
    await _set_setting(session, PEAK_KEY, equity)
    await _set_setting(session, PEAK_AT_KEY, time.time())
    await session.commit()


def breach_message(peak: float, equity: float, limit: float) -> str:
    return (
        f"Equity ${equity:,.2f} is {drawdown_from_peak(peak, equity) * 100:.1f}% below its peak of "
        f"${peak:,.2f}, past the {limit * 100:g}% drawdown limit. New entries are blocked; open positions keep "
        f"their take-profits and stop-losses. Reset it on the Risk tab when you're ready to trade again."
    )
