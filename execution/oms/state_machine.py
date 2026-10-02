from core.models.enums import OrderStatus
from core.exceptions import ExecutionError
from core.logging import setup_logger

logger = setup_logger("OrderStateMachine")


class OrderStateMachine:
    """
    Manages and validates state transitions for orders within the OMS.
    Prevents invalid state changes (e.g., transitioning from FILLED to CANCELED).
    """
    _transitions = {
        OrderStatus.PENDING_NEW: [
            OrderStatus.NEW,
            OrderStatus.PARTIALLY_FILLED,
            OrderStatus.FILLED,
            OrderStatus.CANCELED,
            OrderStatus.REJECTED,
            OrderStatus.EXPIRED,
        ],
        OrderStatus.NEW: [
            OrderStatus.PARTIALLY_FILLED,
            OrderStatus.FILLED,
            OrderStatus.CANCELED,
            OrderStatus.REJECTED,
            OrderStatus.EXPIRED,
        ],
        OrderStatus.PARTIALLY_FILLED: [
            OrderStatus.FILLED,
            OrderStatus.CANCELED,
            OrderStatus.EXPIRED,
        ],
        OrderStatus.FILLED:   [],
        OrderStatus.CANCELED: [],
        OrderStatus.REJECTED: [],
        OrderStatus.EXPIRED:  [],
    }

    # States from which no further transition is possible
    _terminal_states = {
        OrderStatus.FILLED,
        OrderStatus.CANCELED,
        OrderStatus.REJECTED,
        OrderStatus.EXPIRED,
    }

    # Reconciliation-only transitions: a terminal DB status can be proven
    # wrong by the broker's own authoritative state -- e.g. an order this
    # app wrongly marked EXPIRED off a rate-limited/stale lookup while it
    # was still genuinely resting (or had already filled) on Binance the
    # whole time. Never used by the normal WS/ack event path -- only
    # OrderManager._reconcile_one_order, which has just positively
    # confirmed the broker's real state via a direct get_order() call, may
    # reopen a terminal row this way (see
    # OrderManager._apply_execution_report's allow_reconcile_reopen).
    # REJECTED is deliberately excluded: it reflects the broker's own
    # explicit refusal, not an inference this app made, so it is far less
    # likely to be spuriously wrong and is not supported for reopening.
    _RECONCILE_REOPEN_TRANSITIONS = {
        OrderStatus.EXPIRED: [OrderStatus.NEW, OrderStatus.PARTIALLY_FILLED, OrderStatus.FILLED],
        OrderStatus.CANCELED: [OrderStatus.NEW, OrderStatus.PARTIALLY_FILLED, OrderStatus.FILLED],
    }

    @classmethod
    def can_reconcile_reopen(cls, current: OrderStatus, next_state: OrderStatus) -> bool:
        """True if reconciliation (only) may move `current` back to `next_state`."""
        return next_state in cls._RECONCILE_REOPEN_TRANSITIONS.get(current, [])

    @classmethod
    def can_transition(cls, current: OrderStatus, next_state: OrderStatus) -> bool:
        """Returns True if moving from current → next_state is a valid transition."""
        return next_state in cls._transitions.get(current, [])

    @classmethod
    def transition(cls, current: OrderStatus, next_state: OrderStatus) -> OrderStatus:
        """
        Validates and performs the transition.
        Raises ExecutionError if the transition is not allowed.
        Returns the new OrderStatus on success.
        """
        if current == next_state:
            return current

        if not cls.can_transition(current, next_state):
            # The caller decides whether this is an error: a late fill report
            # that the order's final state already includes is expected (e.g.
            # partial-fill reports queued behind a read-back that found the
            # order FILLED) and isn't worth an ERROR line -- these used to
            # reach the dashboard's notification bell dozens at a time.
            logger.debug(
                f"Invalid order state transition: {current.value} → {next_state.value}"
            )
            raise ExecutionError(
                f"Cannot transition order from {current.value} to {next_state.value}"
            )

        logger.debug(f"Order state transitioned: {current.value} → {next_state.value}")
        return next_state

    @classmethod
    def is_terminal(cls, state: OrderStatus) -> bool:
        """
        Returns True if the state is terminal (no further transitions possible).
        Used by the kill switch / cancel flow to skip orders that are already settled.
        """
        return state in cls._terminal_states