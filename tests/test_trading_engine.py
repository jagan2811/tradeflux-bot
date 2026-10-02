"""
Unit tests for the pure (I/O-free) helper functions behind
apps/worker/trading_engine.py's _poll_position_reconciliation grace
period. Constructing a full TradingEngine needs a DB connection, WS
adapters, and a broker at __init__ time, so the actual comparison and
streak-bookkeeping logic is deliberately factored out into free functions
that can be tested without any of that -- see _compute_position_mismatches
and _update_mismatch_streaks's own docstrings.
"""
import pytest

from apps.worker.trading_engine import (
    _compute_dynamic_investment_amount, _compute_position_mismatches,
    _compute_trailing_stop_update, _update_mismatch_streaks,
)
from execution.oms.position_store import PositionSnapshot


def _snap(id_, symbol, side, size, bot_id=1):
    return PositionSnapshot(
        id=id_, bot_id=bot_id, strategy_id="TEST_STRAT", symbol=symbol, side=side,
        size=size, avg_entry_price=100.0, take_profit_price=None, stop_loss_price=None,
    )


class TestComputePositionMismatches:
    def test_matching_long_position_is_not_a_mismatch(self):
        snap = _snap(1, "BTCUSDT", "LONG", 1.0)
        mismatches = _compute_position_mismatches([snap], {"BTCUSDT": 1.0})
        assert mismatches == {}

    def test_matching_short_position_is_not_a_mismatch(self):
        # SHORT is tracked as a positive size, but nets negative on the broker.
        snap = _snap(1, "BTCUSDT", "SHORT", 1.0)
        mismatches = _compute_position_mismatches([snap], {"BTCUSDT": -1.0})
        assert mismatches == {}

    def test_broker_showing_zero_is_a_mismatch(self):
        snap = _snap(1, "BTCUSDT", "LONG", 1.0)
        mismatches = _compute_position_mismatches([snap], {})
        assert set(mismatches.keys()) == {1}
        found_snap, ours, real = mismatches[1]
        assert found_snap is snap
        assert ours == 1.0
        assert real == 0.0

    def test_small_float_noise_within_tolerance_is_not_a_mismatch(self):
        # 1% relative tolerance (min 0.001) absorbs rounding noise between
        # our own size bookkeeping and the broker's reported quantity.
        snap = _snap(1, "BTCUSDT", "LONG", 1.0)
        mismatches = _compute_position_mismatches([snap], {"BTCUSDT": 1.005})
        assert mismatches == {}

    def test_beyond_tolerance_is_a_mismatch(self):
        snap = _snap(1, "BTCUSDT", "LONG", 1.0)
        mismatches = _compute_position_mismatches([snap], {"BTCUSDT": 1.5})
        assert set(mismatches.keys()) == {1}

    def test_multiple_positions_only_flags_the_actual_mismatch(self):
        good = _snap(1, "BTCUSDT", "LONG", 1.0)
        bad = _snap(2, "ETHUSDT", "SHORT", 5.0)
        mismatches = _compute_position_mismatches(
            [good, bad], {"BTCUSDT": 1.0, "ETHUSDT": 0.0}
        )
        assert set(mismatches.keys()) == {2}


class TestUpdateMismatchStreaks:
    def test_new_mismatch_starts_streak_at_one(self):
        streaks = _update_mismatch_streaks({1}, {})
        assert streaks == {1: 1}

    def test_persisting_mismatch_increments(self):
        streaks = _update_mismatch_streaks({1}, {1: 2})
        assert streaks == {1: 3}

    def test_resolved_mismatch_is_dropped_not_just_left_at_its_last_count(self):
        # position 1 was mismatched for 2 checks, then resolved; position 2
        # is newly mismatched this cycle.
        streaks = _update_mismatch_streaks({2}, {1: 2})
        assert streaks == {2: 1}
        assert 1 not in streaks, "a resolved mismatch must not linger in the streak dict"

    def test_no_mismatches_clears_all_streaks(self):
        streaks = _update_mismatch_streaks(set(), {1: 3, 2: 1})
        assert streaks == {}


class TestComputeDynamicInvestmentAmount:
    def test_matches_the_worked_example(self):
        # $10,000 equity, 10% max margin utilization, 20 concurrent slots,
        # 10x leverage -- $1,000 aggregate margin budget / 20 slots = $50
        # margin per bot, x10 leverage = $500 notional, /0.20 envelope =
        # $2,500 investment_amount (so trade_capital = $500 matches the
        # intended per-slot notional exactly).
        amount = _compute_dynamic_investment_amount(
            leverage=10.0, max_concurrent_positions=20,
            max_aggregate_notional_pct=0.10, equity_baseline=10000.0,
        )
        assert amount == pytest.approx(2500.0)

    def test_halving_leverage_halves_the_result(self):
        base = _compute_dynamic_investment_amount(10.0, 20, 0.10, 10000.0)
        halved = _compute_dynamic_investment_amount(5.0, 20, 0.10, 10000.0)
        assert halved == pytest.approx(base / 2)

    def test_doubling_concurrent_slots_halves_the_per_bot_amount(self):
        base = _compute_dynamic_investment_amount(10.0, 20, 0.10, 10000.0)
        doubled_slots = _compute_dynamic_investment_amount(10.0, 40, 0.10, 10000.0)
        assert doubled_slots == pytest.approx(base / 2)

    def test_zero_concurrent_positions_does_not_divide_by_zero(self):
        # Defensive floor: treat 0 (or a negative, malformed setting) as 1
        # slot rather than raising, since this runs unattended every 60s.
        amount = _compute_dynamic_investment_amount(10.0, 0, 0.10, 10000.0)
        assert amount == pytest.approx(_compute_dynamic_investment_amount(10.0, 1, 0.10, 10000.0))


class TestComputeTrailingStopUpdate:
    """
    Unit tests for _poll_trailing_stops's pure ratchet math -- see its own
    docstring for the two invariants (only engages past the activation
    threshold; only ever tightens, never loosens).
    """

    def test_long_below_activation_threshold_does_not_arm(self):
        # Entry 100, current 100.5 -- only a 0.5% favorable move, below a
        # 1% activation threshold.
        result = _compute_trailing_stop_update(
            is_long=True, entry_price=100.0, current_price=100.5,
            current_stop_loss_price=95.0, activation_pct=1.0, distance_pct=0.5,
        )
        assert result is None

    def test_long_past_activation_ratchets_tighter(self):
        # Entry 100, current 102 (2% favorable move, past 1% activation).
        # Candidate = 102 * (1 - 0.5/100) = 101.49, well above the
        # original 95 stop -- must ratchet up to it.
        result = _compute_trailing_stop_update(
            is_long=True, entry_price=100.0, current_price=102.0,
            current_stop_loss_price=95.0, activation_pct=1.0, distance_pct=0.5,
        )
        assert result == pytest.approx(101.49)

    def test_long_pullback_after_arming_never_loosens(self):
        # Stop already ratcheted to 101.49 (see previous test); price
        # pulls back to 101 -- the candidate (101 * 0.995 = 100.495) is
        # BELOW the current stop, so nothing should change.
        result = _compute_trailing_stop_update(
            is_long=True, entry_price=100.0, current_price=101.0,
            current_stop_loss_price=101.49, activation_pct=1.0, distance_pct=0.5,
        )
        assert result is None

    def test_long_new_high_ratchets_again(self):
        # Price extends further to 105 -- must ratchet past the
        # previously-set 101.49 stop.
        result = _compute_trailing_stop_update(
            is_long=True, entry_price=100.0, current_price=105.0,
            current_stop_loss_price=101.49, activation_pct=1.0, distance_pct=0.5,
        )
        assert result == pytest.approx(105.0 * 0.995)

    def test_short_past_activation_ratchets_tighter(self):
        # Entry 100, current 98 (2% favorable move for a short). Candidate
        # = 98 * (1 + 0.5/100) = 98.49, below the original 105 stop --
        # must ratchet down to it.
        result = _compute_trailing_stop_update(
            is_long=False, entry_price=100.0, current_price=98.0,
            current_stop_loss_price=105.0, activation_pct=1.0, distance_pct=0.5,
        )
        assert result == pytest.approx(98.49)

    def test_short_pullback_after_arming_never_loosens(self):
        result = _compute_trailing_stop_update(
            is_long=False, entry_price=100.0, current_price=99.0,
            current_stop_loss_price=98.49, activation_pct=1.0, distance_pct=0.5,
        )
        assert result is None

    def test_no_stop_loss_on_file_returns_none(self):
        # stop_loss_enabled=False (or brackets not placed yet) -- nothing
        # to ratchet; must never fabricate a stop-loss that didn't exist.
        result = _compute_trailing_stop_update(
            is_long=True, entry_price=100.0, current_price=110.0,
            current_stop_loss_price=None, activation_pct=1.0, distance_pct=0.5,
        )
        assert result is None

    def test_non_positive_prices_are_defensive_no_ops(self):
        assert _compute_trailing_stop_update(
            is_long=True, entry_price=0.0, current_price=110.0,
            current_stop_loss_price=95.0, activation_pct=1.0, distance_pct=0.5,
        ) is None
        assert _compute_trailing_stop_update(
            is_long=True, entry_price=100.0, current_price=0.0,
            current_stop_loss_price=95.0, activation_pct=1.0, distance_pct=0.5,
        ) is None


async def test_a_fill_stream_resync_runs_one_at_a_time():
    """A resync asked for while one runs is covered by it, not stacked."""
    import asyncio
    from apps.worker.trading_engine import TradingEngine

    engine = TradingEngine.__new__(TradingEngine)
    engine._resync_running = False
    calls = []
    gate = asyncio.Event()

    class _OrderManager:
        async def reconcile_broker_state(self):
            calls.append("broker")
            await gate.wait()

        async def resolve_stale_orders(self):
            calls.append("stale")

    engine.order_manager = _OrderManager()
    first = asyncio.create_task(engine._resync_with_broker("the fill stream reconnected"))
    await asyncio.sleep(0)
    await engine._resync_with_broker("the fill stream reconnected")
    gate.set()
    await first
    assert calls == ["broker", "stale"] and engine._resync_running is False
