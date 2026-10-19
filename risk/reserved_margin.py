"""
Reserved margin: the Risk tab's Max Margin Utilization and Max Concurrent
Trades split into a Default portion and two reserves that can be switched
off to hold capacity back -- e.g. 5% margin / 50 trades as Default 60%
(3%, 30 trades), Reserve 1 20% (1%, 10) and Reserve 2 20% (1%, 10).

Only the caps an entry is checked against change (RiskEngine.reserve_share):
the Risk tab's own limits, and so dynamic sizing's margin per trade, stay as
set. Switching a reserve off never closes anything -- if more trades are open
than the smaller limit allows, new entries stop until positions close at
their own take-profits and stops and the count is below the limit again.

Shares live in system_settings, the on/off switches in system_flags, so both
survive restarts. Missing rows mean both reserves on at 20% each: exactly the
behaviour before this feature.
"""
import math
from dataclasses import dataclass
from typing import Dict, List, Optional

from sqlalchemy import text

SHARE_KEYS = ("reserve_margin_1_share", "reserve_margin_2_share")      # system_settings
ENABLED_KEYS = ("reserve_margin_1_enabled", "reserve_margin_2_enabled")  # system_flags
DEFAULT_RESERVE_SHARE = 0.20
RESERVE_SHARE_MAX = 0.40          # each reserve
DEFAULT_PORTION_MIN = 0.20        # Default always keeps at least this much


def trade_cap(max_concurrent: int, share: float) -> int:
    """Concurrent trades allowed with `share` of the capacity active (at least one)."""
    return max(1, math.floor(max_concurrent * share + 1e-9))


@dataclass(frozen=True)
class ReservedMargin:
    share_1: float = DEFAULT_RESERVE_SHARE
    share_2: float = DEFAULT_RESERVE_SHARE
    enabled_1: bool = True
    enabled_2: bool = True

    @property
    def default_share(self) -> float:
        return 1.0 - self.share_1 - self.share_2

    @property
    def active_share(self) -> float:
        """The fraction of Max Concurrent Trades / Max Margin Utilization in use."""
        return (self.default_share
                + (self.share_1 if self.enabled_1 else 0.0)
                + (self.share_2 if self.enabled_2 else 0.0))

    def portions(self, max_concurrent: int, max_margin_pct: float) -> List[Dict]:
        """Each portion's share, margin % and trades, for the Risk tab."""
        rows = (("default", "Default margin", self.default_share, True),
                ("reserve_1", "Reserved margin 1", self.share_1, self.enabled_1),
                ("reserve_2", "Reserved margin 2", self.share_2, self.enabled_2))
        caps = [trade_cap(max_concurrent, self.default_share),
                trade_cap(max_concurrent, self.default_share + self.share_1),
                trade_cap(max_concurrent, 1.0)]
        # Trades each portion adds = the step in the cumulative cap, so the
        # three always sum to Max Concurrent Trades.
        added = [caps[0], caps[1] - caps[0], caps[2] - caps[1]]
        return [{"key": key, "label": label, "share": share, "enabled": enabled,
                 "margin_pct": max_margin_pct * share, "trades": n}
                for (key, label, share, enabled), n in zip(rows, added)]


def shares_problem(share_1: float, share_2: float) -> Optional[str]:
    """Why a reserve split can't be saved, or None."""
    for n, share in ((1, share_1), (2, share_2)):
        if not 0.0 <= share <= RESERVE_SHARE_MAX:
            return f"Reserved margin {n} must be 0-{RESERVE_SHARE_MAX:.0%} of the total."
    if 1.0 - share_1 - share_2 < DEFAULT_PORTION_MIN - 1e-9:
        return f"The default margin must keep at least {DEFAULT_PORTION_MIN:.0%} of the total."
    return None


async def read(session) -> ReservedMargin:
    """The saved split and switches; defaults where a row is missing or a
    saved split is out of range."""
    settings = dict((await session.execute(text(
        "SELECT key, value FROM system_settings WHERE key IN ('reserve_margin_1_share', 'reserve_margin_2_share')"
    ))).fetchall())
    flags = dict((await session.execute(text(
        "SELECT key, value FROM system_flags WHERE key IN ('reserve_margin_1_enabled', 'reserve_margin_2_enabled')"
    ))).fetchall())
    try:
        share_1 = float(settings.get(SHARE_KEYS[0], DEFAULT_RESERVE_SHARE))
        share_2 = float(settings.get(SHARE_KEYS[1], DEFAULT_RESERVE_SHARE))
    except (TypeError, ValueError):
        share_1 = share_2 = DEFAULT_RESERVE_SHARE
    if shares_problem(share_1, share_2):
        share_1 = share_2 = DEFAULT_RESERVE_SHARE
    return ReservedMargin(share_1, share_2,
                          enabled_1=bool(flags.get(ENABLED_KEYS[0], True)),
                          enabled_2=bool(flags.get(ENABLED_KEYS[1], True)))


async def save(session, *, share_1: Optional[float] = None, share_2: Optional[float] = None,
               enabled_1: Optional[bool] = None, enabled_2: Optional[bool] = None) -> None:
    """Writes the given fields (the caller validates the shares and commits)."""
    for key, value in ((SHARE_KEYS[0], share_1), (SHARE_KEYS[1], share_2)):
        if value is not None:
            await session.execute(text("""
                INSERT INTO system_settings (key, value) VALUES (:k, :v)
                ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value
            """), {"k": key, "v": float(value)})
    for key, value in ((ENABLED_KEYS[0], enabled_1), (ENABLED_KEYS[1], enabled_2)):
        if value is not None:
            await session.execute(text("""
                INSERT INTO system_flags (key, value) VALUES (:k, :v)
                ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value
            """), {"k": key, "v": bool(value)})
