"""
Offline backtester for the live strategies (Phase 4 of the safety plan).

Replays historical 1-minute candles through the same entry rule, sizing,
risk gates and exits the live engine uses, with fees, slippage measured
from live fills, funding, the daily loss close-all and account
liquidation. Nothing here talks to the trading engine or places orders.

    backtest/data.py                 candles and funding: fetch, cache, align
    backtest/goal_hunter_signals.py  Goal Hunter's entry rule over a whole series
    backtest/simulator.py            the portfolio, minute by minute
    backtest/report.py               stats, confidence ranges, per-period tables
    backtest/run.py                  command line: fetch, validate, run
"""
