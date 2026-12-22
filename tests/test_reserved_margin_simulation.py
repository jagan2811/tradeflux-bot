"""
End-to-end simulation of reserved margin through the real order manager and
the paper broker: entries fill and get their take-profit/stop brackets,
positions close only when price reaches their own take-profit, and each
reserve switch goes the live way (saved to the database, read by the engine).

Scenario (Max Concurrent Trades 50 -> five portions of 10):

  1. Default only             -> 10 open, the rest blocked
  2. Reserves 1, 2, 3, 4 on, one at a time -> 20, 30, 40, 50 open
  3. Reserve 4 off (limit 40) -> nothing closed; blocked while 50..40 are
     open; one entry at 39; blocked again at 40
  4. Reserves 3, 1, 2 off, one at a time (any order) -> the same down to
     30, 20 and 10
  5. All back on              -> 50 again

After every step the open-trade count must agree everywhere: the position
store, the slots counted against the limit (open + pending), the database
and the broker's own positions. A second scenario has the margin cap, not
the trade count, bind.
"""
import asyncio
from types import SimpleNamespace

import pytest
from sqlalchemy import text

from apps.worker.trading_engine import TradingEngine
from core.models.enums import OrderSide, OrderType
from core.models.events import SignalEvent
from risk import reserved_margin
from tests.test_order_manager_integration import _drain, om  # noqa: F401  (om is a fixture)
from tests.test_reserved_margin import saved  # noqa: F401  (restores the reserve rows)

SYMBOLS = [f"ZZSIM{i:03d}USDT" for i in range(160)]
ENTRY, TARGET = 100.0, 111.0      # the om fixture's bot has a 10% take-profit -> 110


class Simulation:
    def __init__(self, om, session):
        self.om, self.session = om, session
        self.engine = SimpleNamespace(risk_manager=om.risk_manager)
        self.next_symbol = 0
        self.timeline = []

    @property
    def limit(self) -> int:
        return self.om.risk_manager.limits.active_trade_cap()

    async def set_reserves(self, *on: int) -> int:
        """Switches the given reserves on and the others off, the live way:
        saved by the dashboard, picked up by the engine."""
        await reserved_margin.save(self.session, enabled={n: n in on for n in reserved_margin.RESERVES})
        await self.session.commit()
        await TradingEngine._load_reserved_margin(self.engine)
        return self.limit

    async def settle(self):
        for _ in range(3):
            await _drain(self.om.broker)
            await asyncio.sleep(0.05)

    async def signals(self, n: int, burst: bool = False):
        """n new entry signals on fresh coins; returns (placed, blocked reasons)."""
        symbols = SYMBOLS[self.next_symbol:self.next_symbol + n]
        self.next_symbol += n
        for s in symbols:
            self.om.broker.mock_prices[s] = ENTRY
            self.om.mark_prices[s] = ENTRY

        def entry(symbol):
            return SignalEvent(strategy_id="TEST_STRAT", bot_id=999, symbol=symbol, side=OrderSide.BUY,
                               order_type=OrderType.MARKET, suggested_quantity=1.0, suggested_price=ENTRY)

        if burst:
            outcomes = await asyncio.gather(*(self.om.submit_entry(entry(s)) for s in symbols))
        else:
            outcomes = [await self.om.submit_entry(entry(s)) for s in symbols]
        await self.settle()
        return sum(1 for o in outcomes if o.client_order_id), [o.blocked_reason for o in outcomes if o.blocked_reason]

    async def reach_targets(self, k: int):
        """Price reaches the take-profit of k open positions; they close there."""
        symbols = sorted(p.symbol for p in self.om.position_store.all_open())[:k]
        for s in symbols:
            self.om.broker.update_mock_price(s, TARGET)
            self.om.mark_prices[s] = TARGET
        await self.settle()

    async def counts(self):
        db_open = (await self.session.execute(text(
            "SELECT COUNT(*) FROM positions WHERE bot_id = 999 AND status = 'OPEN'"))).scalar()
        return {
            "store": self.om.position_store.open_count(),
            "slots": self.om.position_store.committed_count(),
            "database": db_open,
            "broker": len(await self.om.broker.get_positions()),
        }

    async def expect(self, step: str, open_count: int):
        counts = await self.counts()
        self.timeline.append(f"{step:<58} limit {self.limit:>2}  open {counts}")
        assert counts == {k: open_count for k in counts}, f"{step}: {counts}, expected {open_count} everywhere"


async def test_enabling_and_disabling_reserves_end_to_end(om, saved, capsys):
    sim = Simulation(om, saved)
    om.risk_manager.limits.max_concurrent_positions = 50

    # 1. Default margin only: 10.
    assert await sim.set_reserves() == 10
    placed, blocked = await sim.signals(15)
    assert placed == 10 and len(blocked) == 5
    assert all("10/10 open or pending; 10 of 50 with a reserved margin off" in b for b in blocked)
    await sim.expect("1. default only, 15 signals", 10)

    # 2. The reserves on, one at a time: 20, 30, 40, 50.
    for n in (1, 2, 3, 4):
        limit = 10 + 10 * n
        assert await sim.set_reserves(*range(1, n + 1)) == limit
        await sim.expect(f"2. reserve {n} on (before new signals)", limit - 10)
        placed, blocked = await sim.signals(15, burst=True)        # simultaneous
        assert placed == 10 and len(blocked) == 5
        assert all(("reserved margin off" in b) == (n < 4) for b in blocked)
        await sim.expect(f"2. reserve {n} on, 15 simultaneous signals", limit)

    # 3. Reserve 4 off: limit 40, 50 open. Nothing is closed for it.
    assert await sim.set_reserves(1, 2, 3) == 40
    await sim.expect("3. reserve 4 off -- nothing closed", 50)
    for target_count in (49, 45, 41, 40):
        await sim.reach_targets((await sim.counts())["store"] - target_count)
        placed, blocked = await sim.signals(2)
        assert placed == 0 and all(f"{target_count}/40 open or pending" in b for b in blocked)
        await sim.expect(f"3. take-profits -> {target_count} open, entries blocked", target_count)
    await sim.reach_targets(1)
    await sim.expect("3. one more take-profit -> 39", 39)
    placed, _ = await sim.signals(3)
    assert placed == 1                                              # 39 -> 40 only
    await sim.expect("3. at 39: one entry opens, then blocked", 40)

    # 4. The others off, not in order: 30, 20, 10.
    for off, still_on, limit in ((3, (1, 2), 30), (1, (2,), 20), (2, (), 10)):
        assert await sim.set_reserves(*still_on) == limit
        await sim.expect(f"4. reserve {off} off -- nothing closed", limit + 10)
        await sim.reach_targets(10)
        assert (await sim.signals(2))[0] == 0
        await sim.expect(f"4. take-profits -> {limit} open, entries blocked", limit)
        await sim.reach_targets(1)
        placed, _ = await sim.signals(3, burst=True)
        assert placed == 1
        await sim.expect(f"4. at {limit - 1}: one entry opens (of 3 simultaneous)", limit)

    # 5. All back on: 50.
    assert await sim.set_reserves(1, 2, 3, 4) == 50
    placed, _ = await sim.signals(45, burst=True)
    assert placed == 40
    await sim.expect("5. every reserve back on", 50)

    # Every position that closed did so at its own take-profit: none was
    # closed by the reserves (no market/limit close orders at all).
    closed = (await saved.execute(text(
        "SELECT COUNT(*), MIN(realized_pnl) FROM positions WHERE bot_id = 999 AND status = 'CLOSED'"))).one()
    tp_fills = (await saved.execute(text(
        "SELECT COUNT(*) FROM order_executions WHERE bot_id = 999 AND leg = 'TP' AND status = 'FILLED'"))).scalar()
    other_exits = (await saved.execute(text(
        "SELECT COUNT(*) FROM order_executions WHERE bot_id = 999 AND status = 'FILLED' "
        "AND leg IS NOT NULL AND leg NOT IN ('ENTRY', 'TP')"))).scalar()
    # Step 3: 50 -> 39 (11 take-profits); step 4: 11 for each of three reserves.
    assert closed[0] == 44 and tp_fills == 44 and other_exits == 0
    assert closed[1] > 0                                            # each closed in profit

    with capsys.disabled():
        print("\n  Reserved margin simulation (Max Concurrent Trades 50):")
        for line in sim.timeline:
            print("   ", line)
        print(f"    closed at their own take-profit: {closed[0]}, other closes: {other_exits}")


async def test_the_margin_cap_binds_before_the_trade_count(om, saved, monkeypatch):
    """The margin cap is enforced on its own: with $100 positions and a margin cap
    that fits fewer trades than the trade limit, the margin decides."""
    sim = Simulation(om, saved)

    async def equity():
        return 10_000.0

    monkeypatch.setattr(om, "_get_daily_equity_baseline", equity)
    monkeypatch.setattr(om, "_get_current_equity", equity)
    limits = om.risk_manager.limits
    limits.max_concurrent_positions = 50
    # 0.8% x $10,000 x 50x reference leverage = $4,000 of positions = 40 x $100;
    # five portions of $800 (8 positions) each.
    limits.max_aggregate_notional_pct = 0.008

    await sim.set_reserves()
    placed, blocked = await sim.signals(12)
    assert placed == 8 and all("Aggregate notional" in b and "reserved margin off" in b for b in blocked)
    await sim.expect("margin: default only", 8)

    for n in (1, 2, 3, 4):
        await sim.set_reserves(*range(1, n + 1))
        assert (await sim.signals(10, burst=True))[0] == 8
        await sim.expect(f"margin: reserve {n} on", 8 + 8 * n)

    # Reserve 4 off: $3,200 cap with $4,000 open -> blocked until <= $3,100 is open.
    await sim.set_reserves(1, 2, 3)
    await sim.reach_targets(8)
    assert (await sim.signals(2))[0] == 0
    await sim.expect("margin: reserve 4 off, 32 open ($3,200), blocked", 32)
    await sim.reach_targets(1)
    assert (await sim.signals(2))[0] == 1
    await sim.expect("margin: at 31, one entry opens", 32)
