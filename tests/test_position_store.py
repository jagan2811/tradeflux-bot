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


def test_stale_pending_marker_safety_valve_expires():
    """
    If nothing ever clears a pending marker (shouldn't happen given
    on_execution_report/_reconcile_one_order both clear it on every
    terminal outcome), is_flat() must eventually recover on its own
    rather than blocking every future entry for that bot/symbol forever.
    """
    store = PositionStore()
    store.mark_pending(1, "BTCUSDT", "cid-1")

    key = (1, "BTCUSDT")
    cid, _ = store._pending[key]
    store._pending[key] = (cid, utcnow() - timedelta(seconds=_PENDING_ENTRY_MAX_AGE_SECONDS + 1))

    assert store.is_flat(1, "BTCUSDT") is True
    # And the stale marker should have been swept away, not just ignored.
    assert key not in store._pending


def test_pending_marker_just_under_the_safety_valve_age_still_blocks():
    store = PositionStore()
    store.mark_pending(1, "BTCUSDT", "cid-1")
    key = (1, "BTCUSDT")
    cid, _ = store._pending[key]
    store._pending[key] = (cid, utcnow() - timedelta(seconds=_PENDING_ENTRY_MAX_AGE_SECONDS - 5))
    assert store.is_flat(1, "BTCUSDT") is False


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


def test_expired_marker_stops_reserving_like_is_flat():
    store = PositionStore()
    store.mark_pending(1, "ETHUSDT", "cid-eth", notional=250.0)
    key = (1, "ETHUSDT")
    cid, _ = store._pending[key]
    store._pending[key] = (cid, utcnow() - timedelta(seconds=_PENDING_ENTRY_MAX_AGE_SECONDS + 1))
    assert store.committed_count() == 0
    assert store.committed_notional({}) == 0.0

