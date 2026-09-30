"""
Unit tests for execution/oms/position_store.py's pending-entry tracking --
the fix for D8/R2 in ORDER_LIFECYCLE_AUDIT.md (a signal on candle N submits
an entry that hasn't filled yet; a signal on candle N+1, or a concurrent
signal, must not see is_flat()==True and submit a duplicate). No DB/broker
involved -- see test_order_manager_integration.py's
test_concurrent_submit_entry_calls_do_not_create_duplicate_positions for
the full integration-level guarantee this unit enables.
"""
from datetime import timedelta

from core.time_utils import utcnow
from execution.oms.position_store import PositionStore, PositionSnapshot, _PENDING_ENTRY_MAX_AGE_SECONDS


def test_is_flat_true_when_nothing_tracked():
    store = PositionStore()
    assert store.is_flat(1, "BTCUSDT") is True


def test_mark_pending_makes_is_flat_false():
    store = PositionStore()
    store.mark_pending(1, "BTCUSDT", "cid-1")
    assert store.is_flat(1, "BTCUSDT") is False


def test_clear_pending_restores_is_flat():
    store = PositionStore()
    store.mark_pending(1, "BTCUSDT", "cid-1")
    store.clear_pending(1, "BTCUSDT", "cid-1")
    assert store.is_flat(1, "BTCUSDT") is True


def test_clear_pending_with_mismatched_client_order_id_is_a_no_op():
    """
    Guards against a late/duplicate terminal event for an OLD entry
    attempt clearing a marker a NEWER attempt has since set. Shouldn't
    happen given the per-key lock serializing submit_entry, but cheap
    to make safe regardless.
    """
    store = PositionStore()
    store.mark_pending(1, "BTCUSDT", "cid-1")
    store.clear_pending(1, "BTCUSDT", "cid-OTHER-STALE-ATTEMPT")
    assert store.is_flat(1, "BTCUSDT") is False


def test_clear_pending_without_client_order_id_always_clears():
    store = PositionStore()
    store.mark_pending(1, "BTCUSDT", "cid-1")
    store.clear_pending(1, "BTCUSDT")
    assert store.is_flat(1, "BTCUSDT") is True


def test_pending_marker_does_not_affect_other_keys():
    store = PositionStore()
    store.mark_pending(1, "BTCUSDT", "cid-1")
    assert store.is_flat(2, "BTCUSDT") is True
    assert store.is_flat(1, "ETHUSDT") is True


def test_an_old_pending_marker_still_blocks_until_its_outcome_is_known():
    """
    A marker is released by its order's outcome (on_execution_report,
    reconciliation, or OrderManager._release_settled_pending_markers), never
    by age alone -- an entry whose outcome is unknown (Binance unreachable)
    must keep blocking a second entry for the same bot.
    """
    store = PositionStore()
    store.mark_pending(1, "BTCUSDT", "cid-1", notional=100.0)
    key = (1, "BTCUSDT")
    store._pending[key] = ("cid-1", utcnow() - timedelta(seconds=_PENDING_ENTRY_MAX_AGE_SECONDS * 10))

    assert store.is_flat(1, "BTCUSDT") is False
    assert store.committed_count() == 1
    assert store.pending_markers_older_than(_PENDING_ENTRY_MAX_AGE_SECONDS) == [(key, "cid-1")]


def test_a_fresh_marker_is_not_yet_a_release_candidate():
    store = PositionStore()
    store.mark_pending(1, "BTCUSDT", "cid-1")
    assert store.pending_markers_older_than(_PENDING_ENTRY_MAX_AGE_SECONDS) == []


def test_open_position_reports_not_flat_regardless_of_pending_state():
    from database.models.position import Position
    from core.models.enums import PositionSide, PositionStatus

    store = PositionStore()
    position = Position(
        id=42, bot_id=1, strategy_id="TEST", symbol="BTCUSDT",
        side=PositionSide.LONG, size=1.0, avg_entry_price=100.0,
        status=PositionStatus.OPEN,
    )
    store.upsert(position)
    assert store.is_flat(1, "BTCUSDT") is False

    store.remove(1, "BTCUSDT")
    assert store.is_flat(1, "BTCUSDT") is True


# --- Exposure reservations (committed_count / committed_notional) ----------

def _open(store: PositionStore, symbol: str, size: float = 1.0, price: float = 100.0) -> None:
    store._cache[(1, symbol)] = PositionSnapshot(
        id=abs(hash(symbol)), bot_id=1, strategy_id="S", symbol=symbol, side="LONG",
        size=size, avg_entry_price=price, take_profit_price=None, stop_loss_price=None,
    )


def test_pending_entries_count_toward_committed_exposure():
    store = PositionStore()
    _open(store, "BTCUSDT")
    store.mark_pending(1, "ETHUSDT", "cid-eth", notional=250.0)
    assert store.open_count() == 1
    assert store.committed_count() == 2
    assert store.committed_notional({"BTCUSDT": 100.0}) == 350.0


def test_filled_entry_is_not_double_counted():
    store = PositionStore()
    store.mark_pending(1, "ETHUSDT", "cid-eth", notional=250.0)
    _open(store, "ETHUSDT", size=2.5)  # the fill lands before clear_pending runs
    assert store.committed_count() == 1
    assert store.committed_notional({"ETHUSDT": 100.0}) == 250.0


def test_cleared_entry_releases_its_reservation():
    store = PositionStore()
    store.mark_pending(1, "ETHUSDT", "cid-eth", notional=250.0)
    store.clear_pending(1, "ETHUSDT", "cid-eth")
    assert store.committed_count() == 0
    assert store.committed_notional({}) == 0.0
