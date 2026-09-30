"""
Batch 16 of the safety plan: one UTC trading day everywhere, signed Binance
requests on Binance's clock (with one re-sync on -1021), a late exit fee
taken off realized P&L, and one bot per coin enforced by the database.
"""
import asyncio
from datetime import datetime, time as dtime, timezone
from urllib.parse import parse_qs

import httpx
import pytest
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

from core.models.enums import OrderSide, OrderStatus, PositionStatus
from core.models.events import ExecutionReportEvent
from core.time_utils import trading_day, trading_day_start
from database.models.position import Position
from database.repository import TradingRepository
from execution.brokers.binance_rest import BinanceRestClient
from tests.test_order_manager_integration import _open_test_position, om  # noqa: F401


def test_the_trading_day_is_the_utc_date():
    assert trading_day() == datetime.now(timezone.utc).date()
    assert trading_day_start() == datetime.combine(trading_day(), dtime.min)


# --- Binance clock ----------------------------------------------------------------

def _client(handler):
    client = BinanceRestClient()
    client.api_key, client.api_secret = "test-key", "test-secret"
    client._client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    return client


async def test_signed_requests_use_binances_clock(monkeypatch):
    local_now = 1_790_000_000_000
    monkeypatch.setattr("execution.brokers.binance_rest.time.time", lambda: local_now / 1000)
    seen = []

    def handler(request):
        if request.url.path == "/fapi/v1/time":
            return httpx.Response(200, json={"serverTime": local_now + 4000})     # Binance is 4 s ahead
        seen.append(int(parse_qs(request.url.query.decode())["timestamp"][0]))
        return httpx.Response(200, json=[])

    await _client(handler).get_account_balance()
    assert seen == [local_now + 4000]


async def test_a_timestamp_rejection_resyncs_the_clock_and_retries_once(monkeypatch):
    calls = {"time": 0, "order": 0}

    async def no_sleep(_):
        pass

    monkeypatch.setattr("execution.brokers.binance_rest.asyncio.sleep", no_sleep)

    def handler(request):
        if request.url.path == "/fapi/v1/time":
            calls["time"] += 1
            return httpx.Response(200, json={"serverTime": 1_790_000_000_000})
        calls["order"] += 1
        if calls["order"] == 1:
            return httpx.Response(400, json={"code": -1021, "msg": "Timestamp for this request is outside of the recvWindow."})
        return httpx.Response(200, json={"orderId": 1, "status": "NEW"})

    ack = await _client(handler)._request("POST", "/fapi/v1/order", {"symbol": "BTCUSDT"})
    assert ack["status"] == "NEW"
    assert calls == {"time": 2, "order": 2}, "synced up front, re-synced once after -1021, order retried once"


# --- Late exit fee ------------------------------------------------------------------

async def test_an_exit_fee_reported_after_the_fill_comes_off_realized_pnl(om, db_session):
    snap = await _open_test_position(om, om.broker)          # long 1 @ 100, TP 110
    tp_id = f"NXS_EXIT_{snap.id}_TP"
    fill = dict(order_id="TP-1", client_order_id=tp_id, symbol="BTCUSDT", side=OrderSide.SELL,
                status=OrderStatus.FILLED, filled_quantity=1.0, average_price=110.0)

    await om.on_execution_report(ExecutionReportEvent(**fill))                          # no fee yet
    await om.on_execution_report(ExecutionReportEvent(**fill, commission_paid=0.044))   # the fee arrives

    db_session.expire_all()
    position = await db_session.get(Position, snap.id)
    assert position.status == PositionStatus.CLOSED
    assert position.realized_pnl == pytest.approx(10.0 - 0.044)


# --- One bot per coin -----------------------------------------------------------------

async def test_the_database_refuses_a_second_bot_on_the_same_coin(db_session):
    symbol = (await db_session.execute(text("SELECT symbol FROM bots ORDER BY id LIMIT 1"))).scalar()
    if symbol is None:
        pytest.skip("no bots in the test database")
    with pytest.raises(IntegrityError):
        await TradingRepository(db_session).create_bot(
            name="duplicate", symbol=symbol, strategy_id="GOAL_HUNTER_V1",
            icon_str="D", badge_color=None, strategy_params=None,
        )
    await db_session.rollback()
