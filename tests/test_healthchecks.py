"""
Outside-in uptime checks (core/healthchecks.py): what each process reports,
and that a ping never raises or runs when its URL is empty.
"""
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import httpx
import pytest

from core import healthchecks
from core.healthchecks import HealthcheckPinger, engine_problem, supervisor_problem


def test_the_engine_is_healthy_while_candles_arrive_and_reconciliation_succeeds():
    assert engine_problem(uptime=600, candle_age=30, reconcile_age=40) is None
    assert engine_problem(uptime=60, candle_age=None, reconcile_age=None) is None        # starting up
    assert "no candles from Binance for 4 min" == engine_problem(uptime=600, candle_age=240, reconcile_age=40)
    assert "since the engine started" in engine_problem(uptime=600, candle_age=None, reconcile_age=None)
    assert "10 min ago" in engine_problem(uptime=900, candle_age=20, reconcile_age=600)
    assert engine_problem(uptime=900, candle_age=20, reconcile_age=None).startswith("hasn't confirmed")


def test_paused_or_blocked_entries_are_reported_even_while_starting():
    assert engine_problem(uptime=5, candle_age=None, reconcile_age=None,
                          entries_paused="another engine holds the lock") == "entries paused: another engine holds the lock"
    assert "hedge mode" in engine_problem(uptime=5, candle_age=None, reconcile_age=None, account_block="hedge mode")


def test_the_supervisor_reports_a_process_down_for_two_minutes():
    assert supervisor_problem({}) is None
    assert supervisor_problem({"trading_engine": 30}) is None                             # restarting
    assert supervisor_problem({"trading_engine": 300, "monitor_loop": 125}) == \
        "monitor_loop down for 2 min; trading_engine down for 5 min"


async def test_a_ping_posts_to_the_url_and_a_failure_to_url_fail(monkeypatch):
    sent = []

    def handler(request):
        sent.append((str(request.url), request.content.decode()))
        return httpx.Response(200)

    real_client = httpx.AsyncClient
    monkeypatch.setattr(healthchecks.httpx, "AsyncClient",
                        lambda **kw: real_client(transport=httpx.MockTransport(handler), **kw))
    pinger = HealthcheckPinger("engine", "https://hc-ping.com/abc/")
    assert await pinger.ping()
    assert await pinger.ping(ok=False, reason="no candles from Binance for 4 min")
    assert sent == [("https://hc-ping.com/abc", ""), ("https://hc-ping.com/abc/fail", "no candles from Binance for 4 min")]
    assert pinger.last_ok is False


async def test_pings_are_off_without_a_url_and_never_raise(monkeypatch):
    assert not HealthcheckPinger("engine", "  ").enabled
    assert await HealthcheckPinger("engine", "").ping() is False
    real_client = httpx.AsyncClient

    def down(request):
        raise httpx.ConnectError("offline")

    monkeypatch.setattr(healthchecks.httpx, "AsyncClient",
                        lambda **kw: real_client(transport=httpx.MockTransport(down), **kw))
    assert await HealthcheckPinger("engine", "https://hc-ping.com/abc").ping() is False


def test_the_blocking_ping_used_by_the_supervisor():
    received = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            body = self.rfile.read(int(self.headers.get("Content-Length") or 0)).decode()
            received.append((self.path, body))
            self.send_response(200)
            self.end_headers()

        def log_message(self, *args):
            pass

    server = HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.handle_request, daemon=True).start()
    try:
        pinger = HealthcheckPinger("supervisor", f"http://127.0.0.1:{server.server_port}/uuid")
        assert pinger.ping_sync(ok=False, reason="trading_engine down for 5 min")
        assert received == [("/uuid/fail", "trading_engine down for 5 min")]
        assert HealthcheckPinger("supervisor", "http://127.0.0.1:1/nothing").ping_sync() is False
    finally:
        server.server_close()
