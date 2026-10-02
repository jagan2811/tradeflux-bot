"""
How close the account is to liquidation. With cross margin Binance liquidates
when maintenance margin reaches the margin balance -- a margin ratio of 100% --
and nothing watched it (Phase 3 in SAFETY_AUDIT_2026-10-02_REVISED.md). The
monitor checks it (SystemMonitor._check_margin_ratio) and alerts at
MARGIN_WARN_RATIO and MARGIN_CRITICAL_RATIO.
"""
from typing import Optional, Tuple

MARGIN_WARN_RATIO = 0.50
MARGIN_CRITICAL_RATIO = 0.80


def margin_ratio(account: dict, multi_assets: bool) -> Tuple[float, Optional[str]]:
    """
    (ratio, what it's for) from a /fapi/v3/account response: maintenance
    margin / margin balance. In Multi-Assets Mode every asset backs every
    position, so it's the account totals ("account"). Otherwise each margin
    asset (USDT, USDC, ...) stands alone and the worst one counts -- the
    top-level totals then cover USDT only. (0.0, None) with no positions.
    """
    if multi_assets:
        maint, balance = float(account.get("totalMaintMargin") or 0), float(account.get("totalMarginBalance") or 0)
        if maint <= 0:
            return 0.0, None
        return (maint / balance if balance > 0 else float("inf")), "account"

    worst, where = 0.0, None
    for asset in account.get("assets") or []:
        maint, balance = float(asset.get("maintMargin") or 0), float(asset.get("marginBalance") or 0)
        if maint <= 0:
            continue
        ratio = maint / balance if balance > 0 else float("inf")
        if ratio > worst:
            worst, where = ratio, asset.get("asset")
    return worst, where


def margin_level(ratio: float) -> Optional[str]:
    """"critical", "warn" or None for a margin ratio."""
    if ratio >= MARGIN_CRITICAL_RATIO:
        return "critical"
    if ratio >= MARGIN_WARN_RATIO:
        return "warn"
    return None
