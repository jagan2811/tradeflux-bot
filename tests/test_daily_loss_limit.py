"""
Batch 10 (H6/H9 in the 2026-09-29 audit): the daily loss limit is enforced
by the engine before every entry, not only by the monitor's close-all, and
a live account whose equity can't be read fails closed instead of trusting
the local ledger's estimate.
"""
from types import SimpleNamespace

import pytest

import apps.worker.monitor_loop as monitor_loop
from core.exceptions import EquityUnavailableError, RiskViolationError
from database.repository import TradingRepository
from risk.kill_switch import EmergencyKillSwitch
from risk.limits import RiskEngine
from risk.risk_manager import RiskManager
from tests.test_order_manager_integration import _entry, om  # noqa: F401  (om is a fixture)


# --- Equity source ----------------------------------------------------------------

class _FailingBroker:
    async def get_real_equity_usd(self):
        raise RuntimeError("HTTP 503 from /fapi/v2/balance")


class _PaperBroker:
    async def get_real_equity_usd(self):
        return None     # paper mode: no real balance to report


async def test_live_equity_that_cant_be_read_fails_closed(db_session):
    with pytest.raises(EquityUnavailableError, match="HTTP 503"):
        await TradingRepository(db_session).get_risk_equity(_FailingBroker(), 10000.0)


async def test_paper_mode_still_uses_the_local_ledger(db_session):
    equity = await TradingRepository(db_session).get_risk_equity(_PaperBroker(), 10000.0)
    assert isinstance(equity, float)


def test_equity_unavailable_is_a_risk_refusal():
    assert issubclass(EquityUnavailableError, RiskViolationError)   # so an entry is blocked, not crashed


# --- The check itself ----------------------------------------------------------------

def _risk_manager(limit=0.10):
    return RiskManager(
        limits=RiskEngine(max_notional_per_order_pct=1e6, max_daily_drawdown_pct=limit,
                          max_concurrent_positions=100, max_aggregate_notional_pct=1e6),
        kill_switch=EmergencyKillSwitch(SimpleNamespace()),
    )


def test_entries_stop_once_todays_loss_reaches_the_limit():
    rm = _risk_manager(limit=0.10)
    args = dict(symbol="BTCUSDT", price=100.0, quantity=1.0, equity_baseline=10000.0, leverage=5, min_notional=5)

    assert rm.validate_signal(**args, current_equity=9001.0)           # 9.99% down: allowed
    with pytest.raises(RiskViolationError, match="Today's loss 10.0% has reached your 10% daily limit"):
        rm.validate_signal(**args, current_equity=9000.0)
    assert rm.validate_signal(**args)                                   # no equity given: check skipped


# --- In the order manager ---------------------------------------------------------------

async def _spy_orders(om, monkeypatch):
    sent = []
    real_place = om.broker.place_order

    async def spy(*args, **kwargs):
        sent.append(kwargs.get("client_order_id"))
        return await real_place(*args, **kwargs)

    monkeypatch.setattr(om.broker, "place_order", spy)
    return sent


async def test_order_manager_refuses_an_entry_over_the_daily_loss_limit(om, monkeypatch):
    sent = await _spy_orders(om, monkeypatch)

    async def baseline():
        return 10000.0

    async def equity_now():
        return 8800.0                                                   # 12% down

    monkeypatch.setattr(om, "_get_daily_equity_baseline", baseline)
    monkeypatch.setattr(om, "_get_current_equity", equity_now)
    om.risk_manager.limits.max_drawdown = 0.10

    outcome = await om.submit_entry(_entry("ZZEXP3USDT"))

    assert outcome.blocked_reason.startswith("risk: Today's loss 12.0%")
    assert sent == []
    assert om.position_store.committed_count() == 0


async def test_order_manager_refuses_an_entry_when_equity_cant_be_read(om, monkeypatch):
    sent = await _spy_orders(om, monkeypatch)

    async def unavailable():
        raise EquityUnavailableError("Couldn't read account equity from the broker: timeout")

    monkeypatch.setattr(om, "_get_current_equity", unavailable)

    outcome = await om.submit_entry(_entry("ZZEXP4USDT"))

    assert outcome.blocked_reason == "risk: Couldn't read account equity from the broker: timeout"
    assert sent == []


# --- Monitor alert -------------------------------------------------------------------------

async def test_monitor_alerts_once_when_it_cant_check_the_loss_limit(db_session, monkeypatch):
    alerts = []

    async def capture(title, message, level="critical"):
        alerts.append(title)

    monkeypatch.setattr(monitor_loop, "send_alert", capture)
    monitor = monitor_loop.SystemMonitor()
    readings = iter([EquityUnavailableError("timeout")] * 4 + [1e12])

    async def fake_equity(session):
        value = next(readings)
        if isinstance(value, Exception):
            raise value
        return value

    monkeypatch.setattr(monitor, "_get_equity", fake_equity)

    for _ in range(4):
        await monitor._check_global_drawdown()
    assert alerts == ["Daily loss limit can't be checked"], "one alert per outage, after 3 failed checks"

    await monitor._check_global_drawdown()                               # equity readable again
    assert alerts[-1] == "Daily loss limit check restored"
