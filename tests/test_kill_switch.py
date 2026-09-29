"""
Unit tests for risk/kill_switch.py with a fake broker and order manager (no
DB, no network): "stop new entries" must cancel only entry orders and never
protective ones; "close all" must close every position Binance reports --
tracked or not -- retry until flat, and only then cancel leftover orders.
"""
from core.exceptions import OrderNotFoundError
from core.models.enums import ExitReason
from risk.kill_switch import EmergencyKillSwitch, _is_entry_order


class _FakeBroker:
    def __init__(self, open_orders=None, positions=None, fail_cancel_ids=None, stuck_symbols=None):
        self.open_orders = list(open_orders or [])
        self.positions = dict(positions or {})     # symbol -> signed qty
        self.fail_cancel_ids = set(fail_cancel_ids or [])
        self.stuck_symbols = set(stuck_symbols or [])
        self.cancelled = []
        self.placed = []
        self.events = []                           # ordered log of what happened

    async def get_open_orders(self, symbol=None):
        return [o for o in self.open_orders if symbol is None or o["symbol"] == symbol]

    async def cancel_order(self, symbol, client_order_id):
        if client_order_id in self.fail_cancel_ids:
            raise RuntimeError("simulated cancel failure")
        if not any(o["clientOrderId"] == client_order_id for o in self.open_orders):
            raise OrderNotFoundError("gone")
        self.open_orders = [o for o in self.open_orders if o["clientOrderId"] != client_order_id]
        self.cancelled.append(client_order_id)
        self.events.append(("cancel", client_order_id))

    async def get_positions(self):
        return [{"symbol": s, "positionAmt": str(q)} for s, q in self.positions.items() if q]

    async def place_order(self, **kwargs):
        self.placed.append(kwargs)
        self.events.append(("close_untracked", kwargs["symbol"]))
        if kwargs["symbol"] not in self.stuck_symbols:
            self.positions[kwargs["symbol"]] = 0


class _Snap:
    def __init__(self, symbol):
        self.symbol, self.id, self.bot_id = symbol, hash(symbol), 1


class _FakeStore:
    def __init__(self, symbols):
        self.snaps = [_Snap(s) for s in symbols]

    def all_open(self):
        return list(self.snaps)


class _FakeOrderManager:
    def __init__(self, broker, tracked_symbols=()):
        self.broker = broker
        self.position_store = _FakeStore(tracked_symbols)
        self.flatten_calls = []
        self.marked = []

    async def _flatten_position(self, snap, reason, keep_protection=False):
        self.flatten_calls.append((snap.symbol, reason, keep_protection))
        self.broker.events.append(("flatten", snap.symbol))
        if snap.symbol not in self.broker.stuck_symbols:
            self.broker.positions[snap.symbol] = 0

    async def mark_cancelled(self, client_order_id, reason):
        self.marked.append(client_order_id)


def _order(cid, symbol="BTCUSDT", reduce_only=False, **extra):
    return {"clientOrderId": cid, "symbol": symbol, "reduceOnly": reduce_only, **extra}


def _switch(broker, om=None):
    ks = EmergencyKillSwitch(broker)
    ks.CANCEL_RETRY_SECONDS = 0
    ks.CLOSE_ROUND_SECONDS = 0
    ks.CLOSE_ROUNDS = 5
    if om is not None:
        ks.attach_order_manager(om)
    return ks


def test_only_explicitly_non_reduce_only_orders_count_as_entries():
    assert _is_entry_order({"reduceOnly": False})
    assert _is_entry_order({"reduceOnly": "false"})
    assert _is_entry_order({"reduce_only": False})                       # paper broker's shape
    assert not _is_entry_order({"reduceOnly": True})
    assert not _is_entry_order({"reduceOnly": "true"})
    assert not _is_entry_order({})                                       # unknown: leave it alone
    assert not _is_entry_order({"reduceOnly": False, "closePosition": True})


async def test_halt_cancels_entry_orders_and_leaves_protection_alone():
    broker = _FakeBroker(open_orders=[
        _order("NXS_entry1"),
        _order("NXS_EXIT_7_TP", reduce_only=True, type="TAKE_PROFIT_MARKET"),
        _order("NXS_EXIT_7_SL", reduce_only=True, type="STOP_MARKET"),
        {"clientOrderId": "no-flag", "symbol": "BTCUSDT"},
    ])
    om = _FakeOrderManager(broker)
    ks = _switch(broker, om)

    steps = await ks.halt()

    assert ks.is_active is True
    assert broker.cancelled == ["NXS_entry1"]
    assert om.marked == ["NXS_entry1"]
    assert [s["key"] for s in steps] == ["entries_blocked", "entry_orders"]
    assert all(s["state"] == "ok" for s in steps)
    assert "1 unfilled entry order" in steps[1]["text"]


async def test_halt_reports_an_entry_order_it_could_not_cancel():
    broker = _FakeBroker(open_orders=[_order("stuck", symbol="SOLUSDT")], fail_cancel_ids={"stuck"})
    ks = _switch(broker)

    steps = await ks.halt()

    assert steps[-1]["state"] == "warn" and "SOLUSDT" in steps[-1]["text"]


async def test_close_all_closes_tracked_and_untracked_positions_then_cancels_leftovers():
    broker = _FakeBroker(
        positions={"ETHUSDT": 2.0, "DOGEUSDT": -500.0},
        open_orders=[_order("NXS_EXIT_9_TP", symbol="ETHUSDT", reduce_only=True)],
    )
    om = _FakeOrderManager(broker, tracked_symbols=["ETHUSDT"])
    ks = _switch(broker, om)
    progress = []

    async def report(steps):
        progress.append(steps)

    steps, flat = await ks.close_all(report=report)

    assert flat is True
    assert om.flatten_calls == [("ETHUSDT", ExitReason.KILL_SWITCH, True)]   # keep_protection
    [untracked] = broker.placed
    assert untracked["symbol"] == "DOGEUSDT" and untracked["side"] == "BUY"
    assert untracked["reduce_only"] is True and untracked["quantity"] == 500.0
    # The take-profit is cancelled only after every close went out and Binance showed flat.
    assert broker.events.index(("cancel", "NXS_EXIT_9_TP")) > broker.events.index(("flatten", "ETHUSDT"))
    assert {s["key"]: s["state"] for s in steps}["close"] == "ok"
    assert "All 2 position(s) closed" in {s["key"]: s["text"] for s in steps}["close"]
    assert progress, "progress should be reported while closing"


async def test_close_all_keeps_protection_and_reports_failure_when_a_position_will_not_close():
    broker = _FakeBroker(
        positions={"ETHUSDT": 1.0},
        open_orders=[_order("NXS_EXIT_3_TP", symbol="ETHUSDT", reduce_only=True)],
        stuck_symbols={"ETHUSDT"},
    )
    om = _FakeOrderManager(broker, tracked_symbols=["ETHUSDT"])
    ks = _switch(broker, om)

    steps, flat = await ks.close_all()

    assert flat is False
    assert len(om.flatten_calls) == ks.CLOSE_ROUNDS                      # retried every round
    assert "NXS_EXIT_3_TP" not in broker.cancelled                      # never stripped while still open
    close = {s["key"]: s for s in steps}["close"]
    assert close["state"] == "fail" and "ETHUSDT" in close["text"]


async def test_close_all_with_nothing_open_is_a_clean_success():
    ks = _switch(_FakeBroker(), _FakeOrderManager(_FakeBroker()))
    steps, flat = await ks.close_all()
    assert flat is True and {s["key"]: s["text"] for s in steps}["close"] == "No open positions"


def test_reset_lifts_the_entry_block():
    ks = EmergencyKillSwitch(_FakeBroker())
    ks.is_active = True
    ks.reset()
    assert ks.is_active is False
