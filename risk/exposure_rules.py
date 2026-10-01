"""
Correlated-exposure rules shared by the live engine and the backtester.

Altcoin longs mostly move with BTC, so fifty of them are closer to one big
BTC bet than to fifty independent trades. Two rules limit that:

  - A cap on BTC-weighted exposure: each position's notional times its
    coin's beta to BTC (how many % the coin moves per 1% of BTC, measured on
    hourly returns), longs positive and shorts negative. A new entry is
    refused when it would take the total past the cap, a % of equity.
  - A pause after a sharp BTC move: no new longs while BTC is down more than
    a threshold over the last window (no new shorts while it is up as much).

Pure arithmetic, no I/O.
"""
from typing import Iterable, Optional, Tuple

import numpy as np

# A coin's beta counts between these bounds: a negative or near-zero beta
# over a quiet month doesn't make a long a hedge, and one wild coin can't
# take the whole cap.
BETA_FLOOR = 0.0
BETA_CEILING = 3.0
# Weight for a coin without enough history to measure (new listings) --
# treated as moving one-for-one with BTC.
DEFAULT_BETA = 1.0


def rolling_betas(closes: np.ndarray, reference: np.ndarray, lookback: int, min_periods: Optional[int] = None) -> np.ndarray:
    """
    Each coin's beta to the reference at every period, from the `lookback`
    log returns ending at that period's close (no look-ahead: row h only
    uses closes up to row h). `closes` is (periods, coins), `reference`
    (periods,); NaN closes are gaps. Rows without `min_periods` returns
    (default half the lookback) are NaN.
    """
    import pandas as pd

    min_periods = min_periods or max(2, lookback // 2)
    ref = pd.Series(np.log(reference)).diff()
    coins = pd.DataFrame(np.log(closes)).diff()
    out = np.full(closes.shape, np.nan)
    for j in range(closes.shape[1]):
        # BTC's variance over the same hours the coin has (a gap in the coin
        # would otherwise leave covariance and variance on different hours).
        paired = ref.where(coins[j].notna())
        cov = coins[j].rolling(lookback, min_periods=min_periods).cov(paired)
        var = paired.rolling(lookback, min_periods=min_periods).var()
        out[:, j] = (cov / var).to_numpy()
    return out


def beta_weight(beta: Optional[float]) -> float:
    """The weight a position's notional counts with under the cap."""
    if beta is None or not np.isfinite(beta):
        return DEFAULT_BETA
    return float(min(BETA_CEILING, max(BETA_FLOOR, beta)))


def btc_weighted_exposure(positions: Iterable[Tuple[int, float, Optional[float]]]) -> float:
    """Total of side x notional x beta weight over (side, notional, beta) --
    side +1 for a long, -1 for a short."""
    return sum(side * notional * beta_weight(beta) for side, notional, beta in positions)


def exposure_cap_allows(current: float, side: int, notional: float, beta: Optional[float],
                        equity: float, cap_pct: Optional[float]) -> bool:
    """Whether an entry fits under a cap of `cap_pct` % of `equity` on the
    absolute BTC-weighted exposure. An entry that brings the total closer
    to zero (a short against a long book) is always allowed."""
    if cap_pct is None:
        return True
    after = current + side * notional * beta_weight(beta)
    return abs(after) <= equity * cap_pct / 100.0 or abs(after) < abs(current)


def btc_move_blocks(side: int, btc_move_pct: Optional[float], threshold_pct: Optional[float]) -> bool:
    """Whether BTC's move over the window blocks an entry on `side`: a drop
    of `threshold_pct` or more blocks longs, a rise of as much blocks shorts."""
    if threshold_pct is None or btc_move_pct is None or not np.isfinite(btc_move_pct):
        return False
    return btc_move_pct <= -threshold_pct if side > 0 else btc_move_pct >= threshold_pct
