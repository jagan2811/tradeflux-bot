# Confidence Score vs. Trade Performance — Audit and Design

Status: **proposal, awaiting approval.** No code has been changed.
Data figures below are from read-only queries on `trading_db`, 2026-10-02 ~15:40 UTC.

---

## 0. Read this first: what the data can and cannot say today

| Fact (live DB) | Consequence for this feature |
|---|---|
| 18,530 signals stored (since 2026-09-28), **all from one strategy, GOAL_HUNTER_V1** | Any per-strategy split is a split of one strategy for now. |
| Trades taken only at confidence ≥ 80% (current threshold), **BUY only** (shorts off) | Actual results exist only for 80–100%. Below 80%, and for SELL, the only evidence is **simulated**. |
| The ledger starts 2026-10-02 10:52 (account reset today). 132 positions: **82 closed, 50 open**. | About 5 hours of actual history. Nothing statistically meaningful yet. |
| All 82 closed trades closed at **take-profit**: 100% win rate, +$89.27 realized, $4.36 fees | Looks perfect, but see the next row. |
| All 100 bots run **stop-loss disabled, 20× leverage, no time limit**. TP is about 0.58% from entry. | A trade can only close at TP (or manually). A loser **never closes**, so it never counts as a loss. |
| 48 of the 50 open positions are under water: −$88.93 unrealized, worst −3.09% price (about −62% of margin at 20×) | **Net today: about +$0.34**, not +$89. |
| Median closed-trade duration 31 min; median open-trade age 135 min | Short trades finish and get counted; the long ones are the losers still waiting. |

**Bottom line:** with stop-loss off, "win rate by confidence" from closed trades measures only *which trades have finished*, not which were good. The design below treats open trades as **unfinished (censored)**, never as wins. It always shows the mark-to-market of open trades next to realized P&L, and it simulates outcomes under explicit stop-loss rules so bands can be compared fairly.

> Risk note, outside this feature's scope: no stop-loss at 20× means a ~5% adverse move liquidates a position. The peak-drawdown (20%) and daily-loss guards are the only backstops. This is your configuration choice; I'm flagging it because it dominates every number this feature would report.

---

## 1. Audit: current signal → order → trade workflow

```
candle close ─► strategy.process_candle() ─► SignalEvent(confidence 0–1, price, TP, SL)
      │                                                     │
      │                                    trading_engine._enqueue_signal / _signal_worker
      │                                                     │
      ▼                                                     ▼
 SignalRecorder.record(decision)            stale?  → skipped "stale: …"
   └─ signals table (batched, 2 s)          conf < threshold / shorts off → skipped
                                            OrderManager.submit_entry → blocked (risk) | submitted
                                                     │ client_order_id
                                                     ▼
                                   order_executions (leg='ENTRY') ── position_id ──► positions
                                   order_executions (leg='TP'|'SL'|'MANUAL'|…) exit fills ─┘
```

**What already works (keep it):**
- **Every evaluated signal is stored**, including skipped and blocked ones, with confidence as generated (`signals.confidence`, 0–1), price, TP, SL, decision, skip reason and `client_order_id`. Below-threshold signals exist, which makes a counterfactual simulation possible.
- **Linkage:** `signals.client_order_id` → `order_executions` (unique) → `position_id` → `positions`. All 82/82 closed positions link back to their signal. Each signal maps to at most one entry order, and each position to one entry (no pyramiding).
- **Exit cause:** the exit order's `leg` (`TP`, `SL`, `MANUAL`, `TIMEOUT`, `KILL_SWITCH`, `STRATEGY_REVERSAL`), plus `review_reason` for recovered/close-race cases.
- **P&L and fees:** `positions.realized_pnl`, `commission_paid`; funding in `funding_fee_events`. All are reconciled against Binance by the OMS (user stream, 15/30/60 s sweeps, trade-history recovery).
- Existing code to reuse:
  - `analytics/signal_analytics.py` (Signal Analytics tab, status derivation);
  - `backtest/simulator.py` (minute-by-minute TP/SL, same-candle rule = stop fills);
  - `backtest/report.py` (bootstrap by **day**, which handles 100 correlated altcoins);
  - `backtest/version.py` (strategy source fingerprint).

## 2. Gaps and inconsistencies

| # | Gap | Evidence | Impact |
|---|---|---|---|
| G1 | **Signals are pruned after 90 days** (`SIGNAL_RETENTION_DAYS`) | `database/signal_store.py` | History needed for threshold decisions is deleted. |
| G2 | **Reset Account erases outcomes**: it clears `order_executions` and `positions`. Signals survive, so their outcome link breaks. | 277 of 420 submitted signals no longer link to any order | Every reset loses actual results. (`ledger_archive` now keeps copies, but nothing reads them.) |
| G3 | **No candle time on the signal.** `created_at` is the local write time. | 1,398 "same bot/coin/side in one minute" groups are really consecutive candles, recorded either side of the minute | Can't measure signal latency exactly, and can't tell which candle produced a signal. |
| G4 | **Repeated signals are not independent.** One setup fires on many consecutive candles. | Same examples as G3 | Counting each as a sample overstates significance. |
| G5 | **No snapshot of conditions at signal time:** threshold in force, leverage, planned size, SL/TP rule, strategy version | `bot_configs` holds current values only | A config or formula change silently rewrites history's meaning. |
| G6 | **Confidence is a per-strategy heuristic, not a probability.** Formulas differ per strategy, most floor at 0.5, and Grid is fixed at 0.6. | `strategies/*.py` | Bands are **not comparable across strategies**. Analysis must be per strategy, or the user must be warned. |
| G7 | **No market-condition data stored** | No column | "Market conditions at signal" must be added (ATR%, ADX, volume ratio, BTC 1h return). |
| G8 | **No outcome on the signal**: Signal Analytics stops at "executed" | `signal_analytics._STATUS_SQL` | The core of this request. |
| G9 | **Selection is not by confidence alone**: 1,541 signals blocked by the exposure cap, 64 by max positions, 698 stale. Who gets a slot depends on queue order. | `skip_reason` counts | The executed set is a biased sample, even within ≥ 80%. |
| G10 | **No exit reason or leverage column on `positions`.** Exit is inferred from the exit order's `leg`. | Model | Fine to derive, but must handle multiple exit fills and recovered closes. |

## 3. Proposed data design

Three changes, all additive. Nothing in order execution, risk or Binance sync changes behaviour.

### 3.1 Extend `signals`: capture at generation time

New columns, written by `SignalRecorder.record` (already batched off the hot path):

| Column | Type | Purpose |
|---|---|---|
| `candle_close_at` | timestamptz (UTC) | Exchange candle time. Fixes G3 and enables episode grouping and latency. |
| `threshold_at_signal` | float | The `min_signal_confidence` in force |
| `leverage` | float | Bot leverage at signal time |
| `planned_sl_rule` / `planned_tp_rule` | varchar | e.g. `off`, `pct:0.5`, `strategy` (G5) |
| `strategy_version` | varchar(16) | Short hash of strategy source + params (reuses `backtest/version.py`) |
| `features` | JSONB | Market conditions: `atr_pct`, `adx`, `vol_ratio`, `btc_ret_1h`, `trend_1h` (G7), computed from candles ≤ candle close only |

Also:
- **Retention:** make it a setting, default **365 days** (about 1.7M rows/year; small for Postgres, with an index on `(strategy_id, created_at)`).
- **Existing rows:** `candle_close_at` is backfilled as `date_trunc('minute', created_at - 2 s)`, flagged approximate; the other new columns stay NULL ("not recorded").

### 3.2 New `signal_outcomes`: actual results, one row per signal, survives resets

Primary key `signal_id` (FK → signals). Upserted idempotently, so duplicate or late events can't create a second record.

| Group | Columns |
|---|---|
| State | `status`: skipped / blocked / not_filled / rejected / **open** / closed |
| Entry | `position_id`, `entry_client_order_id`, `entry_filled_at`, `entry_price` (avg fill), `filled_qty`, `fill_ratio`, `notional`, `leverage` |
| Exit | `closed_at`, `exit_price` (qty-weighted over all exit fills), `exit_reason` (TP / SL / MANUAL / TIMEOUT / KILL_SWITCH / REVERSAL / LIQUIDATION / RECOVERED / UNKNOWN), `exit_fill_count` |
| Money | `gross_pnl`, `fees`, `funding`, `net_pnl`, `return_on_margin_pct`, `return_on_notional_pct` |
| Path | `mae_pct`, `mfe_pct` (worst and best move while held, from 1m candles), `minutes_to_outcome` (fill → close) |
| Trust | `source` (ledger / ledger_archive / trade_history), `reconciled` (bool), `notes` |

**Builder:** a supervised loop in `monitor_loop` (not the trading engine), every 60 s.
- It finds signals whose ledger state changed and recomputes their row from the ledger.
- Rows are **final once the position is closed and its orders are terminal**. Final rows are never overwritten by an empty ledger after a reset (fixes G2).
- A one-off backfill also reads `ledger_archive` for future resets.

Rules:
- **Win/loss** uses `net_pnl` after fees and funding. Breakeven is reported separately.
- **Open trades are never wins or losses.** They report unrealized P&L only.
- **Partial entry** (the rest cancelled) uses the real filled qty.
- **Several exit fills** (partial TP then manual) are combined: weighted exit price, and `exit_reason` is the leg that closed the last quantity, with `exit_fill_count > 1` noted.
- **Close race / recovered close** uses `exit_reason = RECOVERED`, booked from the real fill the OMS found.
- **Liquidation:** a Binance `autoclose-`/`ADL` fill seen in trade history.
- **Rejected or cancelled-unfilled entries** stay at signal level only. They never enter trade statistics.

### 3.3 New `signal_sim_outcomes`: simulated results, clearly separate

Primary key `(signal_id, rule_set)`. This table covers **every** signal, including skipped and SELL. It is the only way to compare bands below today's threshold.

- Entry is the **next 1m candle's open after `candle_close_at`** (not the signal price), plus a configurable slippage (default 0.02%).
- Exits:
  - TP comes from the signal's own TP;
  - SL comes from the rule set;
  - **if one candle touches both, the stop fills** (same pessimistic rule as the backtester);
  - after the horizon (default 24 h), the trade closes at market and is labelled `TIMEOUT`.
- Fees: taker 0.05% each side, from settings. Funding is applied if `funding_fee_events` or cached rates cover the window; otherwise the row is flagged.
- Prices come from the `candlesticks` table (1m, 111 coins, since 2026-09-08). Missing candles → `NO_DATA`, never a guess.
- Rule sets to start with:
  - `as_live`: the bots' current exits (no SL). Outcome is TP or TIMEOUT, with MAE.
  - `sl_0.5`: SL 0.5% (the bots' configured `stop_loss_pct`).
  - `sl_1.0`.
- Each row stores `sim_version`. A simulator change creates new rows; it doesn't silently rewrite old ones.
- **Isolated-trade simulation** ignores capital, exposure caps and concurrency. The UI says so. A portfolio-level replay is stage 6.

**No look-ahead:**
- features use only candles at or before `candle_close_at`;
- the outcome uses only candles after it;
- the entry is never at a price known before the decision.

**Validating the simulator:** for every *executed* signal, compare the simulated TP/SL and time with the actual one. Report the agreement rate (for example "simulated outcome matched actual in 94% of 82 trades; median time error 1 min"). If agreement is poor, the simulated bands get a warning.

## 4. Statistics and sample-size safeguards

| Safeguard | How |
|---|---|
| **Sample size shown everywhere** | Every band shows `n`. Below **30 closed trades** (configurable), the cell is greyed out and labelled "not enough data". No ranking or colouring is applied to it. |
| **Uncertainty on win rate** | Wilson 95% interval, shown as error bars and "62% (48–74%)". |
| **Uncertainty on P&L / expectancy** | Bootstrap by **UTC day** (reuses `backtest/report.py`), because 100 correlated altcoins win and lose together and per-trade resampling is too optimistic. |
| **Repeated signals** (G4) | Consecutive signals for the same bot/coin/side within 5 min form one **episode**. Significance uses episodes, and the table shows raw signals and independent episodes side by side. |
| **Does confidence predict anything?** | Spearman rank correlation of confidence vs net return (episodes), with a bootstrap CI, plus the logistic-regression slope of win ~ confidence. The headline reads e.g. "No reliable relationship (ρ = 0.04, 95% CI −0.08 to 0.15)" when the CI includes zero. |
| **Threshold comparisons** | The difference in expectancy between thresholds (e.g. ≥85 vs ≥80) gets a bootstrap CI. Several thresholds × filters are tested at once, so a **multiple-comparison note** appears and Holm-adjusted p-values are used. |
| **Overfitting a threshold** | A **walk-forward check**: pick the best threshold on the first half of the period, then show how it did on the second half. |
| **Censoring** | Time-to-outcome uses **Kaplan–Meier**, with open trades censored at "now". "% closed within X min" only counts trades at least X min old. Averages over closed trades only are labelled as such. |
| **Profit factor with no losses** | Shown as "— (no losses yet)", never ∞ or a big number. |
| **Drawdown per band** | Max drawdown of that band's cumulative net P&L in close-time order. Labelled "band in isolation, not the account". |
| **Cross-strategy mixing** (G6) | The "All strategies" view shows a warning that confidence scales differ. The default view is one strategy. |

## 5. Backend and API

New module `analytics/confidence_analysis.py`, with SQL aggregation like `signal_analytics.py`. It reads only `signals`, `signal_outcomes` and `signal_sim_outcomes`, never the live order tables.

| Endpoint | Returns |
|---|---|
| `GET /api/confidence-analysis/overview` | Summary cards, data-quality block (open, unlinked, NO_DATA, approximate times, censored count) |
| `GET /api/confidence-analysis/bands?edges=50,60,70,75,80,85,90,95,100&source=actual\|sim&rule_set=` | Per band: signals, episodes, executed, wins, losses, open, win rate + CI, avg TP/SL time, avg win/loss, net P&L, PF, max DD, expectancy + CI |
| `GET /api/confidence-analysis/thresholds?levels=70,75,80,85,90,95` | Per threshold: qualifying signals, executed, % filtered, win rate, net, PF, avg duration, DD, plus Δ vs the current threshold with CI |
| `GET /api/confidence-analysis/time-to-outcome` | KM curves per band, medians, fastest/slowest, % within 5/10/15/30/60 min |
| `GET /api/confidence-analysis/relationship` | Spearman, logistic slope, walk-forward result |

All endpoints take the shared filters: date range, strategy, coin, side, source (actual / simulated), rule set and minimum n. They are read-only, GET-only and unauthenticated like the other analytics endpoints (they'll sit behind the planned login screen).

**Performance:** aggregate in SQL. Bootstrap runs in Python on per-day totals (hundreds of numbers, not millions). Results are cached for 60 s like sparklines. Indexes: `signal_outcomes(status, closed_at)` and `signal_sim_outcomes(rule_set, signal_id)`.

## 6. Dashboard

**Analytics → Signal Analytics → new "Confidence vs Outcome" view.** It uses the same light theme, cards and Recharts as the existing tab.

```
┌ Filters: [Date range] [Strategy] [Coin] [Side] [Actual | Simulated ▾ rule set] [Bands: preset ▾ / custom] [Min n: 30] ┐
├ Data-quality banner (always visible) ─────────────────────────────────────────────────────────────────────────────────┤
│ "50 trades still open (−$88.93 unrealized) are not counted as wins or losses. Stop-loss is off for all bots, so       │
│  closed trades can only be take-profits. 277 older signals lost their outcome to the 2026-10-02 reset."               │
├ Summary cards ───────────────────────────────────────────────────────────────────────────────────────────────────────┤
│ Signals | Executed | Win rate (CI) | Net P&L (realized + unrealized) | Avg confidence | Median time to outcome (KM)  │
├ Verdict strip ────────────────────────────────────────────────────────────────────────────────────────────────────────┤
│ "Confidence vs return: ρ = …, 95% CI … — no reliable relationship yet (n = 64 episodes)"                              │
├ Band table (sortable, n badge, grey < min n) ────────────┬ Win rate by band, CI error bars ───────────────────────────┤
│ Range | Signals | Trades | W | L | Open | Win% (CI) | …  │ Avg net P&L by band (CI) — TP/SL/Open stacked by band       │
├ Threshold comparison: table + "trades kept vs expectancy" chart, current threshold marked, walk-forward result ───────┤
├ Time to outcome: KM curves per band (TP and SL), % closed within 5/10/15/30/60 min ───────────────────────────────────┤
├ Cumulative net P&L by band (lines) ───────────────────────────────────────────────────────────────────────────────────┤
└ Simulation panel: threshold slider → Actual vs Simulated side by side, assumptions and missing-data list, export CSV ─┘
```

Simulated numbers always carry a "Simulated" badge and a different line style. They are never added to actual totals.

## 7. Implementation stages

Each stage is a separate commit with tests and can be reviewed on its own. Stages 1–2 are the only ones that touch running processes, and only at their edges.

| Stage | Work | Touches live path? |
|---|---|---|
| **1. Capture** | Migration adding the `signals` columns; retention becomes a setting (365 d); `SignalRecorder.record` fills them (candle time, threshold, leverage, rules, version, features from the strategy's already-computed indicators); backfill approximate `candle_close_at` | Yes, but only the buffered recorder. No order logic. |
| **2. Actual outcomes** | `signal_outcomes` table; builder loop in `monitor_loop` under `TaskSupervisor`; backfill the 132 current positions; reset keeps the table | monitor_loop only |
| **3. Simulated outcomes** | `signal_sim_outcomes`; candle-walk simulator (shares the same-candle rule with `backtest/simulator.py`); backfill since 2026-09-28 in `backtest_worker` at low priority; sim-vs-actual agreement report | backtest_worker only |
| **4. Statistics + API** | `analytics/confidence_analysis.py` (Wilson, day bootstrap, episodes, KM, Spearman/logistic, Holm, walk-forward); five GET endpoints | API only |
| **5. Dashboard** | The view in §6 | Frontend only |
| **6. (Optional) Portfolio replay** | Feed a chosen threshold's signals through the backtester's preset signal source, which applies caps, concurrency, capital and fees: "what would ≥85 have done to the account" | backtest_worker only |

## 8. Test plan

| Area | Cases |
|---|---|
| Capture | Confidence stored exactly as generated; candle time is the exchange time, not the local clock; threshold/leverage/version snapshot; features use no candle after close (assert on a crafted series) |
| Linkage | One signal → one entry → one position; skipped/blocked → no outcome trade; rejected and cancelled-unfilled entries → `not_filled`/`rejected`, excluded from trade stats; a submitted signal whose order row is gone → flagged, not dropped silently |
| Outcomes | TP, SL, manual, timeout, kill switch, reversal, close race (`RECOVERED`), liquidation (trade-history `autoclose`); partial entry; partial TP + manual rest; fees + funding in net; open → never win/loss |
| Idempotency | Builder runs twice / concurrently → same rows; a late WS report after final → no change; reset → final rows unchanged |
| Time math | Time to outcome from entry fill (not signal); UTC everywhere; KM with censored rows vs a hand-computed example |
| Statistics | Wilson bounds vs reference values; PF with zero losses; bands with n < min greyed; episode grouping; the day bootstrap is reproducible with a seed; Holm adjustment |
| Simulation | Hand-built candle paths: TP first, SL first, both in one candle → SL, gap through the stop, no data → `NO_DATA`, horizon → `TIMEOUT`; entry is next candle open; no look-ahead (shifting future candles never changes features) |
| Reconciliation | Sum of `signal_outcomes.net_pnl` for closed rows = sum of `positions.realized_pnl` minus funding, to the cent; dashboard totals = API totals = SQL totals |
| Scale | 2M signals + 200k outcomes fixture: every endpoint < 1 s with indexes |
| Regression | Full existing suite (765) stays green; order execution, risk and sync tests untouched |

## 9. Decisions needed from you

1. **Approve the overall design** (three tables, builder in monitor_loop, simulation in backtest_worker)?
2. **Simulation rule sets:** start with `as_live` (no SL), `sl_0.5` and `sl_1.0`, horizon 24 h? Other SL levels can be added later.
3. **Signal retention:** 365 days OK?
4. **Minimum sample size** before a band is ranked: 30 closed trades (independent episodes)?
5. **Start with stages 1–2 now?** Capture is the urgent part: every day without it is history recorded without candle time, threshold or market conditions.
