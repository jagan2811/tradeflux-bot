from strategies.goal_hunter_strategy import GoalHunterStrategy


class GoalHunterTrailingStrategy(GoalHunterStrategy):
    """
    Same confluence entry, ATR-based stop, and position sizing as
    GoalHunterStrategy (see its own docstring for the full derivation) --
    the only thing this variant changes is what happens to a winning
    trade.

    GoalHunterStrategy sizes its take-profit to a specific target_roi_pct
    (10% by default) because it feeds the Goal Board's fixed-size-win
    compounding schedule. That is a poor fit for how big a real move
    actually is across market regimes: a sideways/choppy market might
    only produce a 0.5-1% move, a strong bull leg commonly runs 5-20%,
    and a meme coin can run 50%+ in a single session -- a small fixed
    take-profit exits into the first leg of a big move and gives up
    everything after it.

    This variant instead defaults target_roi_pct an order of magnitude
    higher (100% vs 10%), so the computed take-profit acts as a generous
    safety CEILING rather than the actual expected exit. The real exit
    is left to the bot's own trailing stop-loss
    (bot_configs.trailing_stop_enabled), which ratchets the stop-loss up
    behind price as the trade runs -- see
    TradingEngine._poll_trailing_stops / _compute_trailing_stop_update --
    locking in progressively more of whatever move actually happens
    instead of capping it in advance. Bots created with this strategy
    have trailing_stop_enabled forced on for exactly this reason (see
    api_server.py's create_bot); it does nothing unless the bot also has
    stop_loss_enabled on, since the trailing ratchet needs the position's
    current stop-loss as its baseline.

    Side effect worth knowing: with such a wide ceiling, the
    reject-not-cap min_risk_reward gate (inherited unchanged from
    GoalHunterStrategy) will almost never reject a setup on ratio grounds
    alone anymore -- a 100%/leverage target trivially clears any
    reasonable ratio against a tight ATR stop. That is intentional here:
    the ATR stop and the trailing stop now do the real risk management,
    not the entry-time reward:risk check.
    """

    def __init__(self, *args, target_roi_pct: float = 100.0, **kwargs):
        super().__init__(*args, target_roi_pct=target_roi_pct, **kwargs)
