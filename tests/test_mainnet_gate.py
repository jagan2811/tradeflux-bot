"""
A real (mainnet) account needs a deliberate confirmation to trade (Phase 3 in
SAFETY_AUDIT_2026-10-02_REVISED.md): BINANCE_TESTNET=False alone used to be all
it took for the engine to place real-money orders.
"""
from types import SimpleNamespace

import pytest

from core.exceptions import ConfigurationError
from risk.limits import MAINNET_CONFIRMATION_PHRASE, is_mainnet, require_mainnet_confirmation


def _cfg(mode="live", testnet=False, confirmation=""):
    return SimpleNamespace(TRADING_MODE=mode, BINANCE_TESTNET=testnet, MAINNET_CONFIRMATION=confirmation)


@pytest.mark.parametrize("confirmation", ["", "yes", "true", "trade real money"])
def test_a_real_account_without_the_exact_phrase_is_refused(confirmation):
    with pytest.raises(ConfigurationError, match="REAL money"):
        require_mainnet_confirmation(_cfg(confirmation=confirmation))


def test_a_real_account_with_the_phrase_starts():
    require_mainnet_confirmation(_cfg(confirmation=f"  {MAINNET_CONFIRMATION_PHRASE} "))


@pytest.mark.parametrize("mode, testnet", [("live", True), ("paper", False), ("paper", True)])
def test_demo_and_paper_need_no_confirmation(mode, testnet):
    require_mainnet_confirmation(_cfg(mode=mode, testnet=testnet))
    assert not is_mainnet(_cfg(mode=mode, testnet=testnet))
