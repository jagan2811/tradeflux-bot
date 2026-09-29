"""
Batch 11 (H8 in the 2026-09-29 audit): bot settings are validated on create
and edit -- leverage 1-20x, sensible SL/TP %, a positive investment amount,
a real grid range -- and a refusal comes back as one readable sentence.
"""
import httpx
import pytest

from core.config.settings import settings

VALID_SETTINGS = {
    "investment_amount": 2163, "grids": 20, "stop_loss_pct": 0.5, "take_profit_pct": 1.0,
    "auto_compound": True, "leverage": 20, "max_hold_minutes": None,
}


@pytest.fixture
async def api(db_available, monkeypatch):
    from apps.api.api_server import app

    monkeypatch.setattr(settings, "INTERNAL_API_KEY", "test-key")
    transport = httpx.ASGITransport(app=app, client=("127.0.0.1", 50000))
    async with httpx.AsyncClient(transport=transport, base_url="http://test", headers={"X-API-Key": "test-key"}) as client:
        yield client


@pytest.mark.parametrize("changes, message", [
    ({"leverage": 25}, "Leverage must be at most 20."),
    ({"leverage": 0}, "Leverage must be at least 1."),
    ({"investment_amount": 0}, "Investment amount must be more than 0."),
    ({"stop_loss_pct": 80}, "Stop loss % must be at most 50."),
    ({"take_profit_pct": -1}, "Take profit % must be more than 0."),
    ({"grid_lower": 2.0, "grid_upper": 1.0}, "The grid's lower price must be below its upper price."),
])
async def test_out_of_range_bot_settings_are_refused_with_a_clear_reason(api, changes, message):
    res = await api.post("/api/bots/1/settings", json={**VALID_SETTINGS, **changes})
    assert res.status_code == 422
    assert res.json()["detail"] == message


async def test_creating_a_bot_above_the_leverage_ceiling_is_refused(api):
    res = await api.post("/api/bots", json={"symbol": "BTCUSDT", "strategy": "GOAL_HUNTER_V1", "leverage": 50})
    assert res.status_code == 422
    assert res.json()["detail"] == "Leverage must be at most 20."
