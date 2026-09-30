"""
Strategies in the backtester: the catalogue the Backtesting screen offers,
and the two ways a strategy's entries are produced.

  - StrategyCodeSource runs the strategy's own process_candle, bar by bar,
    exactly as live does -- the backtest stands in for PositionStore, so
    the strategy only signals when its coin is flat. Exact for every
    strategy, and about 5 ms per candle.
  - GoalHunterFastSource computes Goal Hunter's entry rule over whole
    series (backtest/goal_hunter_signals.py; 99.9% agreement with the real
    class, held by tests/test_backtest.py). Used for any strategy that runs
    GoalHunterStrategy.process_candle unchanged (Goal Hunter and Goal Hunter
    Trailing, which only changes defaults).

No strategy closes a position with its own signal: live ignores a signal
while its coin holds a position (OrderManager.submit_entry), so exits are
the take-profit, stop and time limit only -- the same here.
"""
import inspect
import re
from dataclasses import dataclass
from typing import Callable, Dict, List, Optional

import numpy as np

from backtest.data import BarView
from backtest.goal_hunter_signals import GoalHunterParams, compute_signals
from core.models.enums import OrderSide
from core.models.events import CandleEvent
from strategies.goal_hunter_strategy import GoalHunterStrategy
from strategies.registry import StrategyRegistry

# Constructor arguments that aren't strategy parameters.
_NOT_PARAMS = {"self", "strategy_id", "symbol", "bot_id"}

# Parameters that live in the bot's config row, not the constructor. Grid
# needs its levels; Bollinger and Scalper only trade while price is inside
# grid_lower..grid_upper (their built-in default is a BTC range, $25k-45k,
# which would block every altcoin), so they default to no limit here.
_NO_LIMIT = [
    {"name": "grid_lower", "default": 0.0, "type": "float", "required": False},
    {"name": "grid_upper", "default": 1e12, "type": "float", "required": False},
]
_CONFIG_PARAMS = {
    "GRID_V1": [
        {"name": "grid_lower", "default": None, "type": "float", "required": True},
        {"name": "grid_upper", "default": None, "type": "float", "required": True},
        {"name": "grids", "default": 10, "type": "int", "required": False},
    ],
    "BOLLINGER_V1": _NO_LIMIT,
    "SCALPER_PRO_V1": _NO_LIMIT,
}


@dataclass
class Candidate:
    """One entry signal: the coin's column, its direction, and the exit
    levels the strategy asked for (absolute prices, or None to use the
    backtest's configured percentages)."""
    col: int
    side: int
    confidence: float
    signal_price: float
    take_profit_price: Optional[float]
    stop_loss_price: Optional[float]
    recompute_exits_after_fill: bool


def strategy_class(strategy_id: str):
    cls = StrategyRegistry._strategies.get(strategy_id)
    if cls is None:
        raise ValueError(f"Unknown strategy {strategy_id!r}.")
    return cls


def has_fast_path(strategy_id: str) -> bool:
    cls = strategy_class(strategy_id)
    return issubclass(cls, GoalHunterStrategy) and cls.process_candle is GoalHunterStrategy.process_candle


def strategy_params_schema(strategy_id: str) -> List[Dict]:
    """The strategy's parameters and their defaults, read from its constructor."""
    cls = strategy_class(strategy_id)
    params: Dict[str, Dict] = {}
    # A subclass that forwards **kwargs (Goal Hunter Trailing) inherits its
    # parent's parameters; its own defaults win.
    for klass in cls.__mro__:
        if "__init__" not in klass.__dict__ or klass is object:
            continue
        signature = inspect.signature(klass.__init__)
        for name, p in signature.parameters.items():
            if name in _NOT_PARAMS or name in params or p.kind in (p.VAR_POSITIONAL, p.VAR_KEYWORD):
                continue
            default = None if p.default is inspect.Parameter.empty else p.default
            kind = type(default).__name__ if default is not None else "float"
            params[name] = {"name": name, "default": default, "type": kind, "required": p.default is inspect.Parameter.empty}
        if not any(p.kind == p.VAR_KEYWORD for p in signature.parameters.values()):
            break
    return list(params.values()) + _CONFIG_PARAMS.get(strategy_id, [])


def catalog() -> List[Dict]:
    """Every registered strategy: id, a readable name, the first paragraph
    of its docstring, its parameters, and whether it has the fast path."""
    out = []
    for strategy_id, cls in StrategyRegistry._strategies.items():
        doc = inspect.getdoc(cls) or ""
        out.append({
            "id": strategy_id,
            # "GoalHunterStrategy" -> "Goal Hunter", "EMACrossStrategy" -> "EMA Cross".
            "name": re.sub(r"(?<=[a-z])(?=[A-Z])|(?<=[A-Z])(?=[A-Z][a-z])", " ", cls.__name__.replace("Strategy", "")),
            "description": doc.split("\n\n")[0].replace("\n", " ").strip(),
            "params": strategy_params_schema(strategy_id),
            "fast_path": has_fast_path(strategy_id),
        })
    return out


def _split_params(strategy_id: str, params: Dict) -> (Dict, Dict):
    """(constructor kwargs, bot-config fields) from the user's parameters."""
    config_names = {p["name"] for p in _CONFIG_PARAMS.get(strategy_id, [])}
    constructor_names = {p["name"] for p in strategy_params_schema(strategy_id)} - config_names
    unknown = set(params) - constructor_names - config_names
    if unknown:
        raise ValueError(f"{strategy_id} has no parameter(s) {', '.join(sorted(unknown))}.")
    missing = [p["name"] for p in _CONFIG_PARAMS.get(strategy_id, []) if p["required"] and params.get(p["name"]) is None]
    if missing:
        raise ValueError(f"{strategy_id} needs {', '.join(missing)}.")
    return ({k: v for k, v in params.items() if k in constructor_names},
            {k: v for k, v in params.items() if k in config_names})


# --- Signal sources -------------------------------------------------------------------

class GoalHunterFastSource:
    def __init__(self, strategy_id: str, params: Dict, leverage: float):
        cls = strategy_class(strategy_id)
        constructor, _ = _split_params(strategy_id, params)
        defaults = {p["name"]: p["default"] for p in strategy_params_schema(strategy_id)}
        self.params = GoalHunterParams.from_dict({**defaults, **constructor})
        self.leverage = leverage
        self.by_row: Dict[int, List[Candidate]] = {}

    def prepare(self, bars: BarView, min_confidence: float, allow_shorts: bool, first_row: int,
                on_coin: Optional[Callable[[int], None]] = None) -> None:
        for j in range(bars.close.shape[1]):
            if on_coin is not None:
                on_coin(j)
            sig = compute_signals(bars.high[:, j], bars.low[:, j], bars.close[:, j], self.params, self.leverage)
            wanted = (sig.side != 0) & (sig.confidence >= min_confidence)
            if not allow_shorts:
                wanted &= sig.side > 0
            for b in np.nonzero(wanted)[0]:
                row = int(bars.rows[b])
                if row < first_row:
                    continue
                side, price = int(sig.side[b]), float(bars.close[b, j])
                self.by_row.setdefault(row, []).append(Candidate(
                    col=j, side=side, confidence=float(sig.confidence[b]), signal_price=price,
                    take_profit_price=price * (1 + side * sig.take_profit_pct[b] / 100.0),
                    stop_loss_price=price * (1 - side * sig.stop_loss_pct[b] / 100.0),
                    recompute_exits_after_fill=True,
                ))
        for row in self.by_row.values():
            row.sort(key=lambda c: c.col)

    def candidates(self, row: int, bar_index: Optional[int], is_flat: Callable[[int], bool]) -> List[Candidate]:
        return self.by_row.get(row, [])


class _FlatView:
    """Stands in for PositionStore: a strategy asks it whether its coin is flat."""
    def __init__(self, is_flat: Callable[[int], bool]):
        self._is_flat = is_flat

    def is_flat(self, bot_id: int, symbol: str) -> bool:
        return self._is_flat(bot_id)


def _run_sync(coro):
    """Runs a coroutine that never actually waits (process_candle is pure
    computation) without an event loop -- much cheaper per call."""
    try:
        coro.send(None)
    except StopIteration as done:
        return done.value
    coro.close()
    raise RuntimeError("The strategy waited on I/O during a backtest, which isn't supported.")


class StrategyCodeSource:
    def __init__(self, strategy_id: str, params: Dict, leverage: float, symbols: List[str], bot_config: Dict):
        constructor, config_fields = _split_params(strategy_id, params)
        config_defaults = {p["name"]: p["default"] for p in _CONFIG_PARAMS.get(strategy_id, []) if p["default"] is not None}
        self.symbols = symbols
        self.flat: Callable[[int], bool] = lambda col: True
        view = _FlatView(lambda col: self.flat(col))
        self.instances = []
        for j, symbol in enumerate(symbols):
            s = StrategyRegistry.get_strategy(strategy_id, symbol, bot_id=j, **constructor)
            # The strategy's own defaults, then the backtest's bot settings,
            # then its config parameters -- as a live bot's config row would.
            s.config = {**s.config, **bot_config, **config_defaults, **config_fields, "leverage": leverage}
            s.position_store = view
            self.instances.append(s)
        self.min_confidence, self.allow_shorts = 0.0, True
        self.bars: Optional[BarView] = None

    def prepare(self, bars: BarView, min_confidence: float, allow_shorts: bool, first_row: int,
                on_coin: Optional[Callable[[int], None]] = None) -> None:
        self.bars, self.min_confidence, self.allow_shorts = bars, min_confidence, allow_shorts

    def candidates(self, row: int, bar_index: Optional[int], is_flat: Callable[[int], bool]) -> List[Candidate]:
        """Feeds every coin's candle closing at `row` to its strategy (live
        does so whether or not the coin holds a position) and returns the
        signals that pass the confidence and shorts gates."""
        if bar_index is None:
            return []
        self.flat = is_flat
        b = self.bars
        out = []
        for j, strategy in enumerate(self.instances):
            close = b.close[bar_index, j]
            if np.isnan(close):
                continue
            candle = CandleEvent(
                symbol=self.symbols[j], interval=b.interval, open=float(b.open[bar_index, j]),
                high=float(b.high[bar_index, j]), low=float(b.low[bar_index, j]), close=float(close),
                volume=float(b.volume[bar_index, j]) if b.volume is not None else 0.0,
                is_closed=True, timestamp=b.close_datetimes[bar_index],
            )
            signals = _run_sync(strategy.process_candle(candle))
            if not signals:
                continue
            s = signals[0]
            side = 1 if s.side == OrderSide.BUY else -1
            if s.confidence < self.min_confidence or (side < 0 and not self.allow_shorts):
                continue
            out.append(Candidate(
                col=j, side=side, confidence=float(s.confidence), signal_price=float(s.suggested_price or close),
                take_profit_price=s.take_profit_price, stop_loss_price=s.stop_loss_price,
                recompute_exits_after_fill=bool(s.recompute_exits_after_fill),
            ))
        return out


def make_source(strategy_id: str, params: Dict, leverage: float, symbols: List[str], bot_config: Dict,
                force_strategy_code: bool = False):
    if has_fast_path(strategy_id) and not force_strategy_code:
        return GoalHunterFastSource(strategy_id, params, leverage)
    return StrategyCodeSource(strategy_id, params, leverage, symbols, bot_config)
