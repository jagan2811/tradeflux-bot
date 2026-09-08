import pytest

from strategies.grid_strategy import GridStrategy


def make_strategy(**config_overrides):
    s = GridStrategy(strategy_id="GRID_V1", symbol="ETHUSDT", bot_id=2)
    s.config.update({
        "grid_lower": 2000.0,
        "grid_upper": 3000.0,
        "grids": 10,          # spacing = 100
        "investment_amount": 10000.0,
        "stop_loss_pct": 5.0,
        "auto_compound": False,
        **config_overrides,
    })
    return s


def test_grid_spacing():
    s = make_strategy()
    assert s._grid_spacing() == pytest.approx(100.0)


@pytest.mark.parametrize("price,expected_cell", [
    (2000.0, 0),
    (2050.0, 0),
    (2099.99, 0),
    (2100.0, 1),
    (2999.99, 9),
    (3000.0, 9),   # clamped to last cell, not out of range
])
def test_cell_index(price, expected_cell):
    s = make_strategy()
    assert s._cell_index(price) == expected_cell


class FakeCandle:
    def __init__(self, symbol, close):
        self.symbol = symbol
        self.close = close


async def test_first_entry_within_band_generates_buy_signal():
    s = make_strategy()
    signals = await s.process_candle(FakeCandle("ETHUSDT", 2450.0))
    assert len(signals) == 1
    sig = signals[0]
    assert sig.side.value == "BUY"
    assert sig.suggested_price == 2450.0
    # cell 4 (2400-2500) -> take profit at top of that cell = 2500
    assert sig.take_profit_price == pytest.approx(2500.0)
    assert sig.stop_loss_price == pytest.approx(2450.0 * 0.95)
    assert sig.suggested_quantity == pytest.approx((10000.0 / 10) / 2450.0, rel=1e-4)


async def test_no_signal_outside_band():
    s = make_strategy()
    assert await s.process_candle(FakeCandle("ETHUSDT", 1500.0)) == []
    assert await s.process_candle(FakeCandle("ETHUSDT", 3500.0)) == []


async def test_wrong_symbol_ignored():
    s = make_strategy()
    assert await s.process_candle(FakeCandle("BTCUSDT", 2450.0)) == []


async def test_no_reentry_at_same_or_higher_cell(monkeypatch):
    s = make_strategy()
    # First entry marks the position as no-longer-flat.
    monkeypatch.setattr(s, "is_flat", lambda: False)
    s._last_entry_cell = 4
    s._was_flat = False
    assert await s.process_candle(FakeCandle("ETHUSDT", 2480.0)) == []  # still "in position"


async def test_reentry_allowed_after_new_lower_dip():
    s = make_strategy()
    s._last_entry_cell = 4  # last bought in the 2400-2500 cell

    # Same or higher cell -> no new entry.
    signals = await s.process_candle(FakeCandle("ETHUSDT", 2420.0))
    assert signals == []

    # A new lower cell -> allowed.
    signals = await s.process_candle(FakeCandle("ETHUSDT", 2150.0))
    assert len(signals) == 1
    assert signals[0].take_profit_price == pytest.approx(2200.0)


async def test_last_entry_cell_resets_after_flat_transition():
    s = make_strategy()
    s._last_entry_cell = 4
    s._was_flat = False  # was in a position

    # Now flat again (bracket fired) -> memory should reset, allowing
    # re-entry at the same cell.
    signals = await s.process_candle(FakeCandle("ETHUSDT", 2450.0))
    assert len(signals) == 1


async def test_auto_compound_increases_position_size(monkeypatch):
    s = make_strategy(auto_compound=True)
    s._compounded_profit = 500.0  # pretend refresh_config already found $500 realized profit

    signals = await s.process_candle(FakeCandle("ETHUSDT", 2450.0))
    expected_qty = ((10000.0 / 10) + 500.0) / 2450.0
    assert signals[0].suggested_quantity == pytest.approx(expected_qty, rel=1e-4)
