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
            logger.error(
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