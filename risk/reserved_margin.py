"""
Reserved margin: the Risk tab's Max Margin Utilization and Max Concurrent
Trades split into a Default portion and four reserves that can be switched
off to hold capacity back -- e.g. 5% margin / 50 trades as five portions of
20% (1% margin, 10 trades each): 10 trades with only Default, 20 with one
reserve on, up to 50 with all four.

Only the caps an entry is checked against change (RiskEngine.reserve_share):
the Risk tab's own limits, and so dynamic sizing's margin per trade, stay as
set. Switching a reserve off never closes anything -- if more trades are open
than the smaller limit allows, new entries stop until positions close at
their own take-profits and stops and the count is below the limit again.

Shares live in system_settings, the on/off switches in system_flags, so both
survive restarts. A reserve with no saved rows is on, at 20% or whatever
Default can spare: adding reserves (there used to be two) never changes the
limit in use, it only divides Default further.
"""
import math
from dataclasses import dataclass
from typing import Dict, List, Mapping, Optional, Sequence, Tuple

from sqlalchemy import text

RESERVE_COUNT = 4
RESERVES = tuple(range(1, RESERVE_COUNT + 1))
SHARE_KEYS = tuple(f"reserve_margin_{n}_share" for n in RESERVES)      # system_settings
ENABLED_KEYS = tuple(f"reserve_margin_{n}_enabled" for n in RESERVES)  # system_flags
DEFAULT_RESERVE_SHARE = 0.20
RESERVE_SHARE_MAX = 0.40          # each reserve
DEFAULT_PORTION_MIN = 0.20        # Default always keeps at least this much


def trade_cap(max_concurrent: int, share: float) -> int:
    """Concurrent trades allowed with `share` of the capacity active (at least one)."""
    return max(1, math.floor(max_concurrent * share + 1e-9))


@dataclass(frozen=True)
class ReservedMargin:
    """Shares and switches of reserves 1..RESERVE_COUNT, in order."""
    shares: Tuple[float, ...] = (DEFAULT_RESERVE_SHARE,) * RESERVE_COUNT
    enabled: Tuple[bool, ...] = (True,) * RESERVE_COUNT

    @property
    def default_share(self) -> float:
        return round(1.0 - sum(self.shares), 9)

    @property
    def active_share(self) -> float:
        """The fraction of Max Concurrent Trades / Max Margin Utilization in use."""
        # Rounded: 1 - 0.8 is 0.19999999999999996, which would put the margin cap
        # just under its value and refuse the last trade that fits exactly.
        return round(1.0 - sum(share for share, on in zip(self.shares, self.enabled) if not on), 9)

    def portions(self, max_concurrent: int, max_margin_pct: float) -> List[Dict]:
        """Each portion's share, margin % and trades, for the Risk tab."""
        rows = [("default", "Default margin", self.default_share, True)]
        rows += [(f"reserve_{n}", f"Reserved margin {n}", share, on)
                 for n, share, on in zip(RESERVES, self.shares, self.enabled)]
        # Trades each portion adds = the step in the cumulative cap, so they
        # always sum to Max Concurrent Trades.
        out, cumulative, previous_cap = [], 0.0, 0
        for key, label, share, on in rows:
            cumulative += share
            cap = trade_cap(max_concurrent, cumulative)
            out.append({"key": key, "label": label, "share": share, "enabled": on,
                        "margin_pct": max_margin_pct * share, "trades": cap - previous_cap})
            previous_cap = cap
        return out


def shares_problem(shares: Sequence[float]) -> Optional[str]:
    """Why a reserve split can't be saved, or None."""
    for n, share in enumerate(shares, start=1):
        if not 0.0 <= share <= RESERVE_SHARE_MAX:
            return f"Reserved margin {n} must be 0-{RESERVE_SHARE_MAX:.0%} of the total."
    if 1.0 - sum(shares) < DEFAULT_PORTION_MIN - 1e-9:
        return (f"The default margin must keep at least {DEFAULT_PORTION_MIN:.0%} of the total. "
                f"Lower another reserve first.")
    return None


def _complete_split(saved: Sequence[Optional[float]]) -> Tuple[float, ...]:
    """The saved shares, with each missing one at 20% or what Default can spare."""
    spare = 1.0 - DEFAULT_PORTION_MIN - sum(s for s in saved if s is not None)
    out = []
    for share in saved:
        if share is None:
            share = round(max(0.0, min(DEFAULT_RESERVE_SHARE, spare)), 6)
            spare -= share
        out.append(share)
    return tuple(out)


async def read(session) -> ReservedMargin:
    """The saved split and switches; defaults where a row is missing or a
    saved split is out of range."""
    settings = dict((await session.execute(text(
        "SELECT key, value FROM system_settings WHERE key = ANY(:keys)"), {"keys": list(SHARE_KEYS)})).fetchall())
    flags = dict((await session.execute(text(
        "SELECT key, value FROM system_flags WHERE key = ANY(:keys)"), {"keys": list(ENABLED_KEYS)})).fetchall())
    try:
        shares = _complete_split([None if settings.get(k) is None else float(settings[k]) for k in SHARE_KEYS])
    except (TypeError, ValueError):
        shares = ReservedMargin().shares
    if shares_problem(shares):
        shares = ReservedMargin().shares
    return ReservedMargin(shares, tuple(bool(flags.get(k, True)) for k in ENABLED_KEYS))


async def save(session, *, shares: Optional[Sequence[float]] = None,
               enabled: Optional[Mapping[int, bool]] = None) -> None:
    """Writes the whole split and/or the given switches ({reserve number: on});
    the caller validates the shares and commits."""
    for key, value in zip(SHARE_KEYS, shares or ()):
        await session.execute(text("""
            INSERT INTO system_settings (key, value) VALUES (:k, :v)
            ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value
        """), {"k": key, "v": float(value)})
    for n, value in (enabled or {}).items():
        await session.execute(text("""
            INSERT INTO system_flags (key, value) VALUES (:k, :v)
            ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value
        """), {"k": ENABLED_KEYS[n - 1], "v": bool(value)})
