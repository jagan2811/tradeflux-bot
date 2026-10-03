"""
A position's trade size, for analytics.

positions.size is the quantity still open: a take-profit that fills in
pieces shrinks it, and the last piece closes the position without touching
it -- so a closed position's size is its last exit fill, not what was
bought. Live on 3 Oct 2026, 51 of 93 closed positions: e.g. 3,865 WLFI
bought, size 7, so returns as a % of the trade came out ~550x too big
(a +2,244% average on three ~+0.6% take-profits).

Closed trades therefore use their entry fills; open ones the quantity still
open, which is what their unrealized P&L is on. Both SQL fragments assume
the positions table is aliased `p`.
"""

# Coins bought by the position's entry order(s) -- filled_quantity, not
# status, so a partly filled entry whose rest was cancelled still counts.
ENTRY_QTY_JOIN = """
    LEFT JOIN LATERAL (
        SELECT SUM(e.filled_quantity) AS qty FROM order_executions e
        WHERE e.position_id = p.id AND e.leg = 'ENTRY' AND COALESCE(e.filled_quantity, 0) > 0
    ) entry_qty ON TRUE
"""

# Falls back to positions.size for a position with no ENTRY-leg order on
# file (orders from before the leg column existed).
TRADE_SIZE = "(CASE WHEN p.status = 'CLOSED' THEN COALESCE(entry_qty.qty, p.size) ELSE p.size END)"
