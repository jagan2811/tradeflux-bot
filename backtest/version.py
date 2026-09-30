"""
What produced a backtest, so a stored run can be audited and reproduced:
the engine version, the code's git commit, a hash of the strategy's own
source files, and a fingerprint of the cached candles it read.
"""
import hashlib
import inspect
import subprocess
from pathlib import Path
from typing import Dict, Iterable

from backtest.data import _funding_path, _kline_path
from backtest.strategies import strategy_class

# Bump when the simulator's rules change in a way that changes results.
ENGINE_VERSION = "2"

_ROOT = Path(__file__).resolve().parent.parent


def _git(*args: str) -> str:
    try:
        return subprocess.run(["git", *args], cwd=_ROOT, capture_output=True, text=True, timeout=10).stdout.strip()
    except Exception:
        return ""


def strategy_fingerprint(strategy_id: str) -> str:
    """sha256 over the source of the strategy class and every strategy
    class it inherits from (e.g. Goal Hunter Trailing includes Goal Hunter)."""
    digest = hashlib.sha256()
    for cls in strategy_class(strategy_id).__mro__:
        module = inspect.getmodule(cls)
        if module is None or not module.__name__.startswith("strategies."):
            continue
        digest.update(Path(inspect.getfile(cls)).read_bytes())
    return digest.hexdigest()


def data_fingerprint(symbols: Iterable[str], source: str) -> str:
    """sha256 over each cached file's name and size: changes whenever the
    candles a run would read change (a new download, a refetch)."""
    digest = hashlib.sha256()
    for symbol in sorted(symbols):
        for path in (_kline_path(source, symbol), _funding_path(source, symbol)):
            digest.update(f"{path.name}:{path.stat().st_size if path.exists() else 0};".encode())
    return digest.hexdigest()


def run_fingerprint(strategy_id: str, symbols: Iterable[str], source: str) -> Dict[str, str]:
    return {
        "engine_version": ENGINE_VERSION,
        "git_commit": _git("rev-parse", "HEAD"),
        "git_dirty": "yes" if _git("status", "--porcelain", "--", "backtest", "strategies", "risk", "features") else "no",
        "strategy_sha256": strategy_fingerprint(strategy_id),
        "data_sha256": data_fingerprint(symbols, source),
    }
