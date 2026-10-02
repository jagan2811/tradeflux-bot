"""
BT2 of the Backtesting module: runs queued through the API, processed by the
worker, results stored and read back -- and a stopped worker reported only
when a backtest is waiting for it.
"""
import asyncio
from datetime import datetime, timezone

import httpx
import numpy as np
import pytest
from sqlalchemy import text

import backtest.data as data
from backtest import service
from backtest.simulator import BacktestConfig, BacktestResult
from core.config.settings import settings
from tests.test_backtest import FIXTURE

SYMBOL = "TRXUSDT"


@pytest.fixture
def cache(tmp_path, monkeypatch):
    """A candle cache holding the 900-minute TRXUSDT fixture; returns its period."""
    monkeypatch.setattr(data, "DATA_DIR", tmp_path)
    with np.load(FIXTURE) as f:
        k = {x: f[x] for x in ("open_time", "open", "high", "low", "close")}
    k["volume"] = np.ones(len(k["close"]))
    data.save_klines("mainnet", SYMBOL, k)
    start = datetime.fromtimestamp(int(k["open_time"][320]) / 1000, tz=timezone.utc).replace(tzinfo=None)
    end = datetime.fromtimestamp((int(k["open_time"][-1]) + 60_000) / 1000, tz=timezone.utc).replace(tzinfo=None)
    return start, end


@pytest.fixture
async def clean(db_session):
    await db_session.execute(text("DELETE FROM backtest_runs"))
    await db_session.execute(text("DELETE FROM data_downloads"))
    await db_session.execute(text("DELETE FROM process_heartbeats WHERE process_name = 'backtest_worker'"))
    await db_session.commit()
    yield db_session
    await db_session.execute(text("DELETE FROM backtest_runs"))
    await db_session.commit()


async def _queue(session, start, end, **config):
    return await service.create_run(session, "test run", BacktestConfig(**{"allow_shorts": True, **config}),
                                    [SYMBOL], "mainnet", start, end)


# --- Worker ---------------------------------------------------------------------------

async def test_a_queued_run_is_processed_and_its_results_stored(cache, clean):
    start, end = cache
    run_id = await _queue(clean, start, end)
    run = await service.claim_next_run()
    assert run["id"] == run_id and run["status"] == "running"
    assert await service.process_run(run) == "completed"

    clean.expire_all()
    row = (await clean.execute(text("SELECT * FROM backtest_runs WHERE id = :id"), {"id": run_id})).mappings().one()
    assert row["status"] == "completed" and row["progress"] == 1 and row["finished_at"] is not None
    m = row["metrics"]
    trades = (await clean.execute(text("SELECT COUNT(*) FROM backtest_trades WHERE run_id = :id"), {"id": run_id})).scalar()
    assert trades == m["trades"] and m["initial_equity"] == 10_000
    assert m["final_equity"] == pytest.approx(10_000 + m["net_total"])
    equity = (await clean.execute(text("SELECT COUNT(*) FROM backtest_equity WHERE run_id = :id"), {"id": run_id})).scalar()
    daily = (await clean.execute(text("SELECT COUNT(*) FROM backtest_daily WHERE run_id = :id"), {"id": run_id})).scalar()
    assert 0 < equity <= service.MAX_EQUITY_POINTS and daily >= 1
    assert set(row["fingerprint"]) >= {"engine_version", "strategy_sha256", "data_sha256"}


async def test_a_cancel_request_stops_the_simulation(cache, clean):
    start, end = cache
    run_id = await _queue(clean, start, end)
    run = await service.claim_next_run()
    await clean.execute(text("UPDATE backtest_runs SET cancel_requested = TRUE WHERE id = :id"), {"id": run_id})
    await clean.commit()

    state = service._Progress()
    stop = asyncio.Event()
    flusher = asyncio.create_task(service._flush_progress(run_id, state, stop))
    await asyncio.sleep(0.2)
    stop.set()
    await flusher
    assert state.cancel.is_set(), "the flusher passes the request to the simulation"

    out = service._run_simulation(run, service.config_from_dict(run["config"]), state)
    assert out["result"].status == "cancelled"


async def test_a_failing_run_is_marked_failed_with_the_reason(cache, clean):
    start, end = cache
    run_id = await _queue(clean, start, end, strategy_id="GRID_V1")        # no grid levels
    assert await service.process_run(await service.claim_next_run()) == "failed"
    clean.expire_all()
    error = (await clean.execute(text("SELECT error FROM backtest_runs WHERE id = :id"), {"id": run_id})).scalar()
    assert "grid_lower" in error


async def test_runs_cut_off_by_a_restart_are_marked_failed(cache, clean):
    start, end = cache
    run_id = await _queue(clean, start, end)
    await service.claim_next_run()
    assert await service.fail_interrupted() == 1
    clean.expire_all()
    row = (await clean.execute(text("SELECT status, error FROM backtest_runs WHERE id = :id"), {"id": run_id})).one()
    assert row.status == "failed" and "Rerun" in row.error


def test_downsampled_equity_keeps_each_buckets_low():
    n = 10_000
    equity = np.full(n, 100.0)
    equity[4_321] = 60.0                                            # a one-minute dip
    result = BacktestResult(config=BacktestConfig(), symbols=[], trades=[], times=np.arange(n) * 60_000 + 59_999,
                            equity=equity, open_positions=np.zeros(n, dtype=np.int32), exposure=np.zeros(n),
                            limit_days=[], liquidations=[], events=[], initial_equity=100.0)
    rows = service.equity_rows(result, max_points=100)
    assert len(rows) <= 100
    assert min(r["equity_min"] for r in rows) == 60.0


# --- API ------------------------------------------------------------------------------

@pytest.fixture
async def api(cache, clean, monkeypatch):
    from apps.api.api_server import app
    monkeypatch.setattr(settings, "INTERNAL_API_KEY", "test-key")
    transport = httpx.ASGITransport(app=app, client=("127.0.0.1", 50000))
    async with httpx.AsyncClient(transport=transport, base_url="http://test", headers={"X-API-Key": "test-key"}) as client:
        yield client, cache


def _payload(start, end, **extra):
    return {"symbols": [SYMBOL], "start": start.isoformat(), "end": end.isoformat(), "config": {"allow_shorts": True}, **extra}


async def test_setup_endpoints(api):
    client, _ = api
    strategies = (await client.get("/api/backtest/strategies")).json()
    assert len(strategies) == 14 and any(s["fast_path"] for s in strategies)
    assert (await client.get("/api/backtest/defaults")).json()["max_daily_drawdown_pct"] == 0.10
    coins = (await client.get("/api/backtest/coins")).json()
    cached = {c["symbol"]: c for c in coins["cached"]["mainnet"]}
    assert cached[SYMBOL]["first"] < cached[SYMBOL]["last"]


async def test_availability_and_estimate(api):
    client, (start, end) = api
    body = (await client.post("/api/backtest/availability", json=_payload(start, end, symbols=[SYMBOL, "NOPEUSDT"]))).json()
    assert body["ready"] == [SYMBOL] and body["not_ready"] == ["NOPEUSDT"]
    estimate = (await client.post("/api/backtest/estimate", json=_payload(start, end))).json()
    assert estimate["seconds"] > 0 and estimate["fast_path"] is True


async def test_creating_a_run_validates_and_needs_data(api):
    client, (start, end) = api
    bad = await client.post("/api/backtest/runs", json=_payload(start, end, config={"sizing_mode": "risk_per_trade", "sizing_value": 1}))
    assert bad.status_code == 422 and "needs a stop-loss" in bad.json()["detail"]
    backwards = await client.post("/api/backtest/runs", json=_payload(end, start))
    assert backwards.status_code == 422
    missing = await client.post("/api/backtest/runs", json=_payload(start, end, symbols=[SYMBOL, "NOPEUSDT"]))
    assert missing.status_code == 409 and missing.json()["detail"]["not_ready"] == ["NOPEUSDT"]
    ok = await client.post("/api/backtest/runs", json=_payload(start, end, symbols=[SYMBOL, "NOPEUSDT"], skip_missing=True))
    assert ok.status_code == 200 and ok.json()["symbols"] == [SYMBOL]


async def test_writes_need_the_api_key(api):
    client, (start, end) = api
    response = await client.post("/api/backtest/runs", json=_payload(start, end), headers={"X-API-Key": "wrong"})
    assert response.status_code == 401


async def test_results_rename_rerun_and_delete(api):
    client, (start, end) = api
    run_id = (await client.post("/api/backtest/runs", json=_payload(start, end, name="My run"))).json()["id"]
    await service.process_run(await service.claim_next_run())

    detail = (await client.get(f"/api/backtest/runs/{run_id}")).json()
    assert detail["status"] == "completed" and detail["name"] == "My run" and detail["config"]["allow_shorts"] is True
    listed = (await client.get("/api/backtest/runs")).json()
    assert listed[0]["id"] == run_id and listed[0]["trades"] == detail["metrics"]["trades"]

    page = (await client.get(f"/api/backtest/runs/{run_id}/trades?limit=2&sort=net_pnl&direction=desc")).json()
    assert page["total"] == detail["metrics"]["trades"] and len(page["rows"]) <= 2
    if len(page["rows"]) == 2:
        assert page["rows"][0]["net_pnl"] >= page["rows"][1]["net_pnl"]
    assert (await client.get(f"/api/backtest/runs/{run_id}/trades?sort=drop table")).status_code == 422
    assert len((await client.get(f"/api/backtest/runs/{run_id}/equity")).json()) > 0
    assert len((await client.get(f"/api/backtest/runs/{run_id}/daily")).json()) >= 1
    candles = (await client.get(f"/api/backtest/runs/{run_id}/candles",
                                params={"symbol": SYMBOL, "start": start.isoformat(), "end": end.isoformat()})).json()
    assert candles["interval"] == "1m" and len(candles["candles"]) > 100

    assert (await client.patch(f"/api/backtest/runs/{run_id}", json={"name": "Renamed"})).json()["name"] == "Renamed"
    rerun_id = (await client.post(f"/api/backtest/runs/{run_id}/rerun")).json()["id"]
    assert rerun_id != run_id
    assert (await client.post(f"/api/backtest/runs/{rerun_id}/cancel")).json()["status"] == "cancelled"
    assert (await client.delete(f"/api/backtest/runs/{run_id}")).status_code == 200
    assert (await client.get(f"/api/backtest/runs/{run_id}")).status_code == 404


async def test_downloads_are_queued_for_the_worker(api):
    client, _ = api
    response = await client.post("/api/backtest/downloads", json={"symbols": ["btcusdt"], "first_month": "2025-01", "last_month": "2025-02"})
    download_id = response.json()["id"]
    row = (await client.get(f"/api/backtest/downloads/{download_id}")).json()
    assert row["status"] == "queued" and row["symbols"] == ["BTCUSDT"]
    future = await client.post("/api/backtest/downloads", json={"symbols": ["BTCUSDT"], "first_month": "2025-01", "last_month": "2099-01"})
    assert future.status_code == 422


async def test_health_reports_a_stopped_worker_only_when_a_backtest_waits(api, db_session):
    client, (start, end) = api
    health = (await client.get("/api/health")).json()
    assert "backtest_worker" not in {p["key"] for p in health["problems"]}
    await client.post("/api/backtest/runs", json=_payload(start, end))
    health = (await client.get("/api/health")).json()
    assert "backtest_worker" in {p["key"] for p in health["problems"]}


# --- BT4: analytics, comparison, exports ------------------------------------------------

async def test_analytics_compare_and_exports(api):
    client, (start, end) = api
    first = (await client.post("/api/backtest/runs", json=_payload(start, end, name="A"))).json()["id"]
    await service.process_run(await service.claim_next_run())
    second = (await client.post("/api/backtest/runs", json=_payload(start, end, name="B", config={"allow_shorts": True, "stop_loss_mode": "fixed", "stop_loss_pct": 1.0}))).json()["id"]
    await service.process_run(await service.claim_next_run())

    a = (await client.get(f"/api/backtest/runs/{first}/analytics")).json()
    trades = (await client.get(f"/api/backtest/runs/{first}")).json()["metrics"]["trades"]
    assert sum(e["trades"] for e in a["exits"]) == trades
    assert sum(s["trades"] for s in a["sessions"]) == trades
    assert sum(c["trades"] for c in a["coins"]) == trades
    assert sum(b["count"] for b in a["distribution"]) <= trades           # open trades without a return are left out
    assert len(a["monthly"]) >= 1 and set(a["risk_reward"]) >= {"payoff_ratio", "breakeven_win_rate"}

    compared = (await client.get(f"/api/backtest/compare?ids={first},{second}")).json()
    assert [r["id"] for r in compared] == [first, second]
    assert compared[1]["config"]["stop_loss_mode"] == "fixed" and compared[0]["equity"][0]["return_pct"] is not None
    assert (await client.get("/api/backtest/compare?ids=x")).status_code == 422

    csv_text = (await client.get(f"/api/backtest/runs/{first}/trades.csv")).text.strip().splitlines()
    assert csv_text[0].startswith("trade_no,symbol,side") and len(csv_text) == trades + 1
    equity_csv = (await client.get(f"/api/backtest/runs/{first}/equity.csv")).text.strip().splitlines()
    assert equity_csv[0] == "t,equity,equity_min,open_positions,exposure" and len(equity_csv) > 1


# --- Part B: trade filters, filtered totals, cost breakdown ---------------------------------

async def test_trade_filters_totals_and_costs(api):
    client, (start, end) = api
    run_id = (await client.post("/api/backtest/runs", json=_payload(start, end, config={"allow_shorts": True}))).json()["id"]
    await service.process_run(await service.claim_next_run())
    base = f"/api/backtest/runs/{run_id}/trades"
    everything = (await client.get(base, params={"limit": 10_000})).json()
    rows = everything["rows"]
    assert everything["summary"]["trades"] == len(rows) == everything["total"]
    assert everything["summary"]["net"] == pytest.approx(sum(r["net_pnl"] for r in rows))

    longs = (await client.get(base, params={"side": "long", "limit": 10_000})).json()
    shorts = (await client.get(base, params={"side": "short", "limit": 10_000})).json()
    assert all(r["side"] > 0 for r in longs["rows"]) and all(r["side"] < 0 for r in shorts["rows"])
    assert longs["total"] + shorts["total"] == len(rows)

    if rows:
        cut = sorted(r["entry_time"] for r in rows)[len(rows) // 2]
        later = (await client.get(base, params={"start": cut, "limit": 10_000})).json()
        earlier = (await client.get(base, params={"end": cut, "limit": 10_000})).json()
        assert later["total"] + earlier["total"] == len(rows)
        assert all(r["entry_time"] >= cut for r in later["rows"])
        csv_lines = (await client.get(f"{base}.csv", params={"start": cut})).text.strip().splitlines()
        assert len(csv_lines) == later["total"] + 1
    assert (await client.get(base, params={"side": "sideways"})).status_code == 422

    costs = (await client.get(f"/api/backtest/runs/{run_id}/analytics")).json()["costs"]
    assert costs["entry_fees"] == pytest.approx(sum(r["entry_fee"] for r in rows))
    assert costs["exit_fees"] == pytest.approx(sum(r["exit_fee"] for r in rows))
    assert costs["slippage_estimate"] >= 0 and costs["traded_value"] > 0 if rows else True
