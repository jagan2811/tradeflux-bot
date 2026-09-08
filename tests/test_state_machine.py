import pytest

from core.models.enums import OrderStatus
from core.exceptions import ExecutionError
from execution.oms.state_machine import OrderStateMachine


def test_pending_new_to_new_is_valid():
    assert OrderStateMachine.transition(OrderStatus.PENDING_NEW, OrderStatus.NEW) == OrderStatus.NEW


def test_new_to_filled_is_valid():
    assert OrderStateMachine.transition(OrderStatus.NEW, OrderStatus.FILLED) == OrderStatus.FILLED


def test_filled_is_terminal_and_rejects_further_transitions():
    with pytest.raises(ExecutionError):
        OrderStateMachine.transition(OrderStatus.FILLED, OrderStatus.CANCELED)


def test_canceled_to_filled_is_invalid():
    with pytest.raises(ExecutionError):
        OrderStateMachine.transition(OrderStatus.CANCELED, OrderStatus.FILLED)


def test_same_status_is_a_no_op_not_an_error():
    assert OrderStateMachine.transition(OrderStatus.FILLED, OrderStatus.FILLED) == OrderStatus.FILLED


def test_is_terminal():
    assert OrderStateMachine.is_terminal(OrderStatus.FILLED)
    assert OrderStateMachine.is_terminal(OrderStatus.REJECTED)
    assert not OrderStateMachine.is_terminal(OrderStatus.NEW)
    assert not OrderStateMachine.is_terminal(OrderStatus.PENDING_NEW)
