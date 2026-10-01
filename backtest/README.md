# Backtesting

Replays the bot's strategies over historical candles with the live engine's
own rules, so a result shows how a strategy *would have* behaved — not a
forecast. Nothing here places orders or touches live positions, orders or
settings: the worker never imports the broker, the OMS or the engine
(`tests/test_backtest_controls.py` enforces it).

## Using it

**Dashboard → Analytics → Backtesting.** Pick a strategy, coins, timeframe,
period and your capital and risk settings, then Run backtest. Runs queue to
the backtest worker; results open when done. Results have Overview,
Analytics and Trades tabs and an Export menu (trades CSV/Excel, equity CSV,
configuration JSON, full report as PDF via the browser's print dialog).
Compare puts up to four runs side by side; History keeps every run.

Starting a run needs the dashboard's API key (key icon, top right), like
every other control.

Command line, for scripting:

```
python -m backtest.run download --first 2025-09 --last 2026-08        # history (data.binance.vision)
python -m backtest.run run --source mainnet --start 2025-09-01 --end 2026-09-01 \
    --set strategy_id=EMA_CROSS_V1 timeframe=15m stop_loss_mode=fixed stop_loss_pct=2 \
    --param fast_period=9
python -m backtest.run validate --start 2026-09-30T02:41 --end 2026-09-30T10:40   # against live
```

## How it fits together

| Piece | File |
|---|---|
| Candles and funding: fetch, cache, index, align, resample | `data.py` |
| Goal Hunter's entry rule over whole series (fast path) | `goal_hunter_signals.py` |
| Strategy catalogue and the two signal sources | `strategies.py` |
| The portfolio, minute by minute | `simulator.py` |
| Metrics and confidence ranges | `report.py` |
| Run fingerprint (engine, git commit, strategy source, data) | `version.py` |
| Queue, progress, cancel, stored results | `service.py` |
| The supervised worker process | `worker.py` |
| Endpoints (`/api/backtest/...`) | `apps/api/backtest_api.py` |
| Tables (runs, trades, equity, daily, events, downloads) | migration `c4e7a1d9f2b6` |

The worker runs under `scripts/supervisor.py` at below-normal CPU priority,
one job at a time (a year of 100 coins needs ~2.5 GB). A run cut off by a
restart is marked failed with "rerun it".

## Data

- **Real market** (`mainnet`): Binance's public monthly archives from
  data.binance.vision, checksum-verified, imported into `data/klines/mainnet`
  and `data/funding/mainnet`. The screen offers to download missing months.
- **Demo exchange** (`demo`): the demo exchange the live bot trades on
  (its own prices and thin books), fetched from its public endpoints.
- `data/klines/<source>/index.json` records each coin's candles per month so
  coverage checks don't open the files. A coin needs at least half the
  period's candles to be included; missing minutes are simply skipped, as
  live never receives them.
- `data/` and `backtest_results/` are not in git.

## The rules each minute

1. **Resting exits** fill on the minute's range: stop when the low reaches it
   (high for a short), take-profit when the high does. **If one candle
   touches both, the stop fills** — a candle can't show which came first, so
   the unfavourable reading is taken. A position past its holding limit
   closes at the minute's close.
2. **Funding** is charged or paid at each coin's funding times (a long pays a
   positive rate), on the position's value at the mark.
3. **The account is marked** at the close. Daily drawdown protection (from
   the UTC day's start or its peak) closes everything or holds, and stops new
   entries until the next UTC day. A max daily loss in dollars stops new
   entries. At or below maintenance margin (a flat 1% of notional) the
   account is liquidated. Trailing stops ratchet on the close (live polls
   every 15 s) using live's own ratchet (`risk/position_rules.py`).
4. **New entries** come from candles closing this minute at the strategy's
   timeframe, if the coin is flat and they pass live's gates: confidence,
   shorts, concurrent positions, per-order and aggregate notional caps (5% ×
   20 = 100% of equity by default), free margin, and the daily checks.

**Correlated exposure** (off by default, as live today;
`risk/exposure_rules.py`). Altcoin longs mostly move with BTC, so two
optional entry rules limit the book acting as one big BTC bet:

- *BTC-weighted cap* (`max_btc_exposure_pct`): each position counts its
  notional × its coin's beta to BTC (slope of hourly log returns over the last
  `beta_lookback_hours`, default 30 days, from hours already closed; bounded
  0–3, 1 when there isn't enough history). Longs add, shorts subtract; an
  entry that would take the total past the cap — % of the UTC day's starting
  equity — is refused. For scale: today's caps allow 100% of equity in
  notional, and a typical altcoin's beta is above 1.
- *BTC drop pause* (`btc_drop_pause_pct`, `btc_drop_window_minutes`): no new
  longs while BTC is down that much over the window (no new shorts while
  it's up as much).

Signals refused by either rule are counted in the summary
(`entries_blocked`); a pause starting is a risk event. They need BTCUSDT's
candles, loaded alongside the coins.

**No look-ahead:** a signal only uses candles up to and including the one
that just closed; it fills at that close; its exits are checked from the next
minute on.

**Fills and costs.** Entries fill at the signal candle's close moved against
you by the entry slippage; take-profits and stops at their trigger moved
against you by the exit slippage (a stop fills past its trigger); close-alls
at the close. Defaults were measured from live fills (30 Sep 2026): entry
0.11%, exit 0.14%, close-all 0.15%, fee 0.04% per side. Every order the bot
sends is a market order, so only the taker fee applies.

**Limit orders** (off by default — live sends market orders).
`entry_order="limit"`: the entry rests at the signal close (less
`limit_offset_pct`) from the next minute for `limit_timeout_minutes`,
holding its slot, notional and margin, and fills at its own price with
`maker_fee_pct` only when a candle trades *through* it (`limit_fill_on_touch`
also counts a touch — the order's place in the queue is unknown, so the
default is the cautious reading). Unfilled, it expires; drawdown protection
and the daily loss stop cancel it. `take_profit_order="limit"`: the
take-profit fills at its price with the maker fee by the same rule; stops
stay market orders. The summary counts limit entries placed, filled,
expired and cancelled.

Live, 28 Sep–1 Oct 2026 (309 entries): entry slippage averaged 0.11%
(median 0.06%), and almost none of it was price moving between the signal
and the order (median 0.00%) — it's the book's spread and depth. A limit at
the signal price would have filled 67% of the time within a minute, 88%
within five.

**Sizing.** *Live*: the margin budget split across the position slots ×
leverage (Dynamic Position Sizing). *Fixed $*: position value. *Margin $*:
margin × leverage. *% free*: a share of equity not already used as margin,
× leverage. *Risk %*: sized so hitting the stop loses that share of equity
(needs a stop). The quantity comes from the signal candle's close, as live's
strategies compute it; slippage moves the fill, not the quantity.

**Exit levels** come from `risk/position_rules.compute_exit_levels` — the same
function live uses: the strategy's own take-profit and stop (re-anchored on
the real entry when it asks for that), or the configured percentages.

## Strategies

- **Their own code**, bar by bar, with the backtest standing in for the
  position store — exact for all 14, but roughly 0.1–5 ms per candle.
- **Fast path** for Goal Hunter and Goal Hunter Trailing: the same entry rule
  over whole series; it agrees with the real class on 99.9% of minutes (the
  rest are threshold edges from the EMA's seeding) and trades identically on
  the test sample. A year of 100 coins takes about 2 minutes (6 in the
  worker, at low priority).
- **Timeframes** other than 1m feed the strategy resampled candles (UTC
  boundaries); exits are still checked every minute. Live bots run on 1m, so
  other timeframes test a different system.
- No strategy closes a position with its own signal — live ignores signals
  while a coin holds a position — so exits are take-profit, stop, trailing
  stop, time limit, drawdown close-all, liquidation, or open at the end.

## Metrics

| Metric | Meaning |
|---|---|
| Net, return, CAGR | Equity change; CAGR compounds it to a yearly rate (a month or more only) |
| Realized · still open | Closed trades' results · open positions marked at the last price (no exit fee) |
| Win rate | Share of closed trades with a positive net result |
| Profit factor | Gross profit ÷ gross loss of closed trades (below 1 loses money) |
| Expectancy | Average net result per trade, open ones at their final mark |
| 95% range by day | Bootstrap over whole UTC days — keeps the coins' correlation, unlike resampling single trades |
| Payoff ratio, break-even win rate | Average win ÷ average loss; the win rate needed to break even is 1 ÷ (1 + payoff) |
| Max drawdown, duration, recovery | Deepest fall from a previous high, when it started and bottomed, and whether/when equity got back |
| Daily worst drawdown | Each UTC day's lowest point against its start, with the protection limit |
| Return % on a trade | Net result ÷ the trade's margin — below −100% is a loss bigger than the margin, possible on cross margin |
| Worst move against | The deepest the price went against the entry while the trade was open |

## Reproducing a run

Each run stores its full configuration and a fingerprint: engine version,
git commit (with a "+" if strategy, risk or backtest code had uncommitted
changes), a hash of the strategy's source files, and a hash of the cached
candle files it read. Rerun uses the stored configuration; identical
configuration and data give identical results.

## Validation

- Live window 30 Sep 2026 02:41–10:40 UTC (`backtest.run validate`): 67
  entries vs live's 56, 38 take-profits vs 29, $0.77 vs $0.81 per
  take-profit, 70 vs 67 median minutes to close. The rest of the gap: live's
  missed candles and which coins won the last free slots.
- Every control has hand-computed scenario tests (`tests/test_backtest*.py`).

## Limits

- The coin list is today's: coins delisted during the period are missing,
  which flatters results.
- Real-market candles with fill costs measured on the demo exchange (thinner
  books) — conservative for the real market.
- No order book: fills don't depend on size, and there are no partial fills.
- Maintenance margin is a flat 1% of notional rather than Binance's tiers;
  liquidation is account-wide (cross margin).
- One candle can't show intrabar order — the stop-first rule is pessimistic.
- A strategy's own code is slow at 1m over many coins; the screen shows the
  estimate before running.
- Past results don't predict future ones.
