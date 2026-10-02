# Safety & Capital-Protection Audit — Revised — 2026-10-02

**Scope:** whole repository at commit `e3e355b` (master, no uncommitted code changes). Signal → risk → sizing → order → Binance → fill → position → exit → DB → dashboard, plus emergency stop, reconciliation, recovery, concurrency, market data, security and observability.

**Relationship to the earlier report:** `SAFETY_AUDIT_2026-10-02.md` was written this morning against the same commit. This is an independent second pass:
- I re-read the order path and re-checked every finding in that report against the code.
- I looked for what it missed.
- This file is self-contained and supersedes it.

**What changed from the earlier report:**
- **One finding was wrong:** the earlier #14 ("no DB constraint for one OPEN position per bot+coin").
  - Migration `9524fb4ae246` creates the partial unique index `ux_positions_one_open_per_bot_symbol`.
  - It exists in the live database (verified with `pg_indexes`).
  - Only the docstring in `database/models/position.py` is stale.
- **Six new findings:** N1–N6 below.
  - **N1:** limit exit orders lose partial fills that race a cancel.
  - **N2:** Reset Account re-bases the daily loss limit.
  - **N3:** sizing has no risk-per-trade control.
  - **N4:** a halt can be acknowledged while a limit entry is still reaching Binance.
  - **N5:** bots start un-paused before their status is read.
  - **N6:** a reduce-only rejection can close a position in the ledger without booking its P&L.
- **One live-state fact the earlier report left out:** **dynamic sizing is ON.** It sizes entries with each bot's 5x leverage, while the risk caps use a fixed 20x reference (see N3).
- **Every other finding:** re-verified against the code, with file and line references below.

**Method:**
- Read in full:
  - `execution/oms/order_manager.py`, `position_store.py`, `state_machine.py`, `idempotency.py`
  - `execution/brokers/binance_rest.py` and `live_broker.py`
  - `market_data/adapters/binance_user_stream.py` and `binance_ws.py`
  - `risk/*.py`
  - `apps/worker/trading_engine.py` and `monitor_loop.py`
  - `core/singleton_lock.py`, `core/alerting.py`, `core/config/settings.py`
  - `strategies/base_strategy.py` and `goal_hunter_strategy.py`
- Read the relevant parts:
  - `database/repository.py`
  - `apps/api/api_server.py` (auth, risk settings, position edits, emergency, resume, reset-account, restart)
  - `apps/api/dependencies.py`
  - the dashboard's TP/SL edit handlers
  - `scripts/supervisor.py` and `scripts/reset_local_state_after_exchange_reset.py`
- Ran read-only SQL against the live database: a connection with `default_transaction_read_only = on`.
- Ran the test suite against its isolated database (`trading_db_test`, paper mode, empty keys; `tests/conftest.py` refuses the live DB name).

**No code was modified.**

**Evidence labels:**
- **Confirmed bug:** the code itself demonstrates it.
- **Weakness:** a design that creates a demonstrable risk.
- **Potential:** plausible, but needs runtime evidence.
- **Unverified:** can't be established from the code.

**What was actually executed:**
1. Test suite (isolated DB): result in §11.
2. Read-only SQL against the live database, at DB time 08:56 UTC. Results in §2.

None of the failure scenarios in §11 was run against Binance. Each one is traced through the code and labelled that way.

---

## 1. Executive Summary

**The order-management core is well built for a single-operator bot:**
- Write-ahead order rows (`PENDING_NEW`) before every broker call.
- No retries of order-placing POSTs on an ambiguous error, so a timeout can't double-submit.
- An unknown outcome is settled by asking Binance about that exact client id.
- A per-(bot, coin) lock on every mutation path.
- A portfolio lock around check-and-reserve.
- Pending entries reserve exposure.
- Equity reads fail closed.
- The DB emergency flag is re-read before every entry.
- Order status and position change commit in one transaction.
- Two-way broker↔DB reconciliation.
- Missing-TP guard.
- Untracked-position and liquidation detection.
- Resumable emergency actions.
- A DB-enforced one-open-position-per-bot+coin index.

**The remaining risk is concentrated in five places:**

1. **Loss containment depends on running processes, not on orders at Binance.**
   - Cross margin, and stop-loss can be switched off per bot.
   - Per-trade loss is bounded only by the stop (when on). Daily loss is bounded only by a 10% daily close-all that the monitor *requests* and only the engine *executes*.
   - There is no multi-day drawdown limit.
   - The daily limit can be **re-based in the same day** by the Reset Account wipe (**N2**).
2. **Fills are handled on the socket's only reader.**
   - A handler exception tears the user-data socket down (#1).
   - Protective-order placement and webhooks run inline (#2).
   - Late fills are repaired by reconciliation, but seconds to minutes late.
3. **Limit take-profits (ON in the live config) changed what three things mean:**
   - A TP edit on the wrong side of the market **closes the position at once** (#3).
   - A partly filled limit entry has **no position record and no TP for up to 5 min** (#4).
   - A partial fill on a limit exit that races a cancel or replace is **dropped from the ledger** (**N1**).
4. **Sizing is notional-based, not risk-based (N3).**
   - No setting limits the loss of one trade.
   - "Max Margin Utilization" is a notional cap at a fixed 20x.
   - Dynamic sizing (ON) sizes at each bot's 5x, so the two numbers mean different things.
5. **Unsafe fallbacks:**
   - If the `system_settings` rows are missing, the engine silently runs at the `.env` aggregate cap (0.50 × 20 = **10× equity**), above the dashboard's own maximum (#6).

**Observed live state at DB time 08:56 UTC (2026-10-02):**
- `TRADING_MODE=live`, `BINANCE_TESTNET=True` (Binance demo).
- 0 open positions, 0 open orders, 0 order rows (ledger wiped at 08:17 UTC by Reset Account).
- All 100 bots are Goal Hunter and **Stopped**.
- Kill switch off. Fill stream connected. Last broker reconcile 10 s before the snapshot.
- `bot_configs` for all 100 bots: leverage 5x, stop-loss **ON**. Goal Hunter overrides the 0.5% stop with an ATR stop.
- Risk settings (DB):
  - Max concurrent 50
  - Aggregate 0.05 → 100% of equity in notional
  - Daily loss 10%
- Execution flags: limit entries ON, limit take-profits ON, **dynamic sizing ON**, shorts OFF.
- Today's baseline: $10,861.40.

**Verdict:**
- **Development, simulation and demo trading:** suitable.
- **A small, controlled real-money test:** only after the Phase 1 items in §15.
- **Production with meaningful capital:** not yet.

---

## 2. Current Architecture & Actual Execution Flow

**Processes.** Four processes, kept alive by `scripts/supervisor.py`:
- Restart with back-off from 5 s to 60 s.
- A Windows job object kills the children if the supervisor dies.
- A named mutex stops a second supervisor.
- A healthchecks.io ping.

| Process | Role | Can place orders? |
|---|---|---|
| `trading_engine` | Market WS, 100 strategies, OMS, user-data stream, every poller, emergency executor | **Yes, the only one** |
| `monitor_loop` | Daily-loss check every 5 s (equity cached 10 s), stale-order watchdog, anomaly scans, engine-heartbeat watch | No (read-only REST) |
| `api_server` | Dashboard API. Writes *requests* (close, TP/SL edit, emergency, settings) as DB rows | No |
| `backtest_worker` | Backtests | No |

**Source of truth:**

| Data | Truth | How the app follows it |
|---|---|---|
| Orders, positions | Binance | Order rows reconciled by `resolve_stale_orders` (15 s; resting orders recheck at 300 s) and `reconcile_broker_state` (30 s, both directions). Positions compared every 60 s. Untracked positions detected (2 checks). |
| Equity | Binance | `get_total_margin_balance_usd`, cached 10 s. Fails closed with `EquityUnavailableError`. |
| Open-position cache | DB | In-memory `PositionStore`, seeded from the DB at startup (`position_store.py:89`). |
| Emergency state | DB | `system_flags.kill_switch_active` plus the `emergency_events` rows. |

**Entry → exit path (verified in code):**
1. A closed 1m kline reaches `TradingEngine.handle_message` (`trading_engine.py:1427`), then `FeatureEngine.process_candle`, then each strategy. Goal Hunter returns a `SignalEvent`: notional = `investment_amount × 0.20`, with an ATR stop and a fee-adjusted TP.
2. The signal goes on a queue (`_enqueue_signal`, max 1000). The serial `_signal_worker` runs `_process_signal`, which:
   - drops it if the candle is >20 s old;
   - applies the confidence gate;
   - applies the shorts gate.
3. `OrderManager.submit_entry` (`order_manager.py:241`) runs under the bot+coin lock:
   - `is_flat`
   - blocked-coin and untracked-coin checks
   - quantity cap
   - equity baseline and current equity (both fail closed)
   - leverage push
   - min notional
   - **under `_portfolio_lock`:** `validate_signal` (daily loss, per-order cap, concurrent count, aggregate notional), the BTC cap, the idempotency check, the `PENDING_NEW` row, then `mark_pending` (the reservation).
4. `_entry_block_reason` re-reads the DB kill flag (`:349`). `_place_and_track` sends a GTC LIMIT at the signal price (limit entries ON).
5. The fill arrives on the user-data stream → `on_execution_report` → `_apply_execution_report`. Order status and the new position commit in **one transaction** (`:939-945`). After the commit, `_place_exit_brackets` places the SL (STOP_MARKET algo) and the TP (reduce-only LIMIT), with retries and widening.
6. Exit fill → `_book_exit_fill`: close (or shrink) the position, book P&L, cancel sibling legs.

**Background loops.** About 27 `create_task` calls in `TradingEngine.start` (`trading_engine.py:1572-1626`), all fire-and-forget:
- emergency loop (LISTEN/NOTIFY plus a 5 s poll)
- reconciliations: 15 s, 30 s, 60 s
- naked-position guard: 60 s
- limit-entry expiry: 15 s
- close, TP and SL request pollers: 5 s
- timeouts, trailing stops
- settings pollers
- engine health, account modes, funding, roster, watchlist, healthcheck

**Compared with an event-driven OMS:** the design is "write-ahead order log + inline event application + periodic reconciliation". That's sound. The gaps:
- No durable inbound event queue.
- No explicit `SUBMIT_UNKNOWN` / `RECONCILE_REQUIRED` states (`PENDING_NEW` plus `review_reason` play that role).
- Cancels are recorded optimistically (N1).

---

## 3. Critical Bugs Found

"Prior #n" means the finding was in the earlier report and has been re-verified. "N" means new in this pass.

| # | Issue | File / Line | Severity | Root Cause | Financial / Operational Impact | Recommended Fix |
|---|---|---|---|---|---|---|
| 1 (prior #1) | Any exception while handling a fill reconnects the user-data stream and drops events buffered on the old socket | `binance_user_stream.py:131-134` (handler awaited inside the `try`), `:144-152` (generic `except` → reconnect) | 🟠 HIGH, confirmed | Handler errors are treated as connection errors | Fills, cancels and fees go missing until reconciliation (15–60 s, sometimes minutes). Positions show open after they've closed, and TP/SL siblings aren't cancelled promptly | Catch per message. Never let a handler error close the socket. Put events on an internal queue (#2). Reconcile immediately after every reconnect |
| 2 (prior #2) | Fill handling blocks the socket: an entry fill places SL/TP legs (up to 4 attempts × 10 s REST timeout each) and awaits webhooks inside the read loop | `order_manager.py:1076-1092`, `:967-968`. Called from `binance_user_stream.py:202`. `core/alerting.py:30-32` (5 s, awaited) | 🟠 HIGH, confirmed | One reader, synchronous side effects | When many entries fill on the same minute close, later fills wait seconds to minutes. Positions run without a TP or SL for longer | Read loop → `asyncio.Queue` → workers per bot+coin. TP/SL placement and alerts become separate tasks |
| 3 (prior #3) | TP edit with limit TPs ON: a price on the wrong side of the market becomes a marketable reduce-only LIMIT and **closes the position at once** | No side check in the UI (`react-dashboard-light.html:3918-3923`), the API (`api_server.py:305`, `gt=0` only) or `_update_exit_bracket` (`order_manager.py:1545-1689`). The existing test `test_a_refused_take_profit_edit_is_recorded_once_not_retried` covers only TAKE_PROFIT_MARKET, where Binance refuses with -2021 | 🟠 HIGH, confirmed | The safety relied on Binance refusing a crossed *trigger*. A LIMIT has no trigger to refuse | A typo (7.90 instead of 8.90 on a long) closes the position at market instead of moving the target | Validate in the API and the OMS against the mark price: long TP > mark, short TP < mark (and the reverse for SL). Return a clear 400 |
| 4 (prior #4) | A partly filled LIMIT entry has no position, no TP and no SL until the order is terminal (≤5 min timeout) | `order_manager.py:969-980` (comment still says "Entries are all MARKET orders"), `:939` (position only on FILLED or terminal-with-fills) | 🟠 HIGH with stop-loss on (live config), confirmed | Positions are created only on a terminal status | Real exposure with no protective orders and no ledger row for up to 5 min. The reservation does count it | Open the position on the first partial fill. Arm TP/SL for the filled quantity. Resize on later fills, or cancel the rest |
| 5 (N1) | **Cancels are recorded blindly as CANCELED.** A partial fill of a limit exit that races its own cancel is rejected as "out-of-order" and never booked. A CANCELED exit with fills isn't booked at all | `_cancel_and_mark` writes CANCELED without a read-back (`order_manager.py:714-742`). It's used by `_finish_exit_edit` (`:1698-1705`, replaced TP/SL) and `_flatten_position` (`:2203-2204`, re-priced limit close). The state machine rejects CANCELED→PARTIALLY_FILLED (`:906-910`; `state_machine.py:36-39`). Exits are booked only on FILLED or PARTIALLY_FILLED (`:941-944`) | 🟠 HIGH for ledger correctness, 🟡 MEDIUM for capital; confirmed by code path | Optimistic terminal write. Contrast `mark_cancelled` (`:459-470`), which already reads back limit *entries* | With limit TPs ON: edit a TP while the old one is partly filling, or re-price a limit close. The ledger keeps the full size while Binance holds less. Later exits and closes are sized wrong (reduce-only clips them). Realized P&L is lost. A persistent LEDGER MISMATCH needs manual repair, because `recover_closed_position` only runs when Binance is flat | After cancelling a LIMIT exit, read the order back (`get_order`) and apply the real status and quantity through `_apply_execution_report`. Book an exit's partial quantity when it reaches CANCELED or EXPIRED with fills |
| 6 (prior #5) | Close-all (manual or drawdown) is carried out only by `trading_engine`. Nothing alerts on a request left unacknowledged | `risk/emergency_events.py` (request only); `trading_engine.py:445-491` (only executor); `monitor_loop.py:142-150` (requests and never re-checks) | 🟠 HIGH, weakness | Separation of duties with no fallback | If the engine is hung or down during a breach, nothing closes. The only defence is the engine-down alert plus a human acting on Binance | Monitor: a request not `acknowledged_at` within 15 s → CRITICAL alert. Optionally a minimal reduce-only flatten fallback in the monitor |
| 7 (prior #6) | Unsafe fallback limits: missing `system_settings` rows → `.env` `MAX_AGGREGATE_NOTIONAL_PCT=0.50` → **10× equity** notional, above the dashboard maximum of 0.30 (6×). DB values aren't range-checked by the engine | `settings.py` (0.50); `trading_engine.py:277-285` (built from `.env`), `:738-784` (overrides only when a row exists; no bounds check); `api_server.py:268` (`le=0.30`) | 🟠 HIGH, confirmed | Two sources of truth with different ranges | After a DB reset or a missing row, the account can take 10× the intended exposure | Missing or out-of-range settings → block entries with a reason. Range-check `.env` at startup |
| 8 (prior #7) | The daily-loss limit is per UTC day only. Its baseline is the first equity reading after 00:00 UTC, including open unrealized P&L. No cumulative or max-drawdown limit | `repository.py:605-626`; `monitor_loop.py:84-150`; `limits.py:116-133` | 🟠 HIGH, weakness | Day-scoped design | At −9% at midnight the limit resets to a fresh 10%. Consecutive losing days compound with no stop | High-water-mark drawdown limit and/or rolling 7-day limit, persisted |
| 9 (N2) | **Reset Account re-bases the daily loss limit in the same day** and deletes the order and position audit trail | The wipe deletes `daily_equity_snapshots`, `order_executions`, `positions` and `funding_fee_events` (`scripts/reset_local_state_after_exchange_reset.py:50,142-145`). It then calls `_rebase_fresh_account_baseline` (`api_server.py:3618-3622`); Resume calls it again (`:3301`). Gates: kill switch on and Binance flat (`:3590-3616`). Both are true right after a close-all | 🟠 HIGH for real money, 🟢 LOW on demo; confirmed | A demo-reset helper with no live-money guard | On a real account: hit the 10% limit → close-all → Reset Account → baseline = lower equity → Resume passes "loss within limit" → another 10% the same day. All local trade history is gone | Refuse the wipe when `BINANCE_TESTNET=False` (or require a separate typed override). Never delete `daily_equity_snapshots`. Archive (don't delete) orders and positions |
| 10 (N3) | **No risk-per-trade control; the sizing and cap leverages don't match** | `goal_hunter_strategy.py:209-212` (fixed notional = `investment_amount × 0.20`, independent of stop distance). `position_rules.py:19-40` (dynamic sizing uses the **bot's** leverage). `limits.py:39-51` (caps use a **fixed 20×**). Dynamic sizing is ON in the live DB | 🟡 MEDIUM, weakness | Sizing and caps are notional-based | The loss per stopped trade varies with each coin's ATR, and nothing bounds it. "Max Margin Utilization 5%" is really 100% of equity in notional (5% × 20), while dynamic sizing fills only about 25% of that at 5×. Raising bot leverage to 20× quadruples every entry without touching any cap | Add `max_risk_per_trade_pct`: quantity = equity × risk% ÷ stop distance, clipped by the notional caps. Use one leverage notion. Relabel "Max Margin Utilization" as "Max total notional (× equity)" |
| 11 (prior #8) | Binance algo `TRIGGERED` is mapped to `FILLED` | `binance_rest.py:562`, `:610` | 🟡 MEDIUM, confirmed | TRIGGERED means "the child order was created", not "filled" | The order goes terminal before price and quantity are known. The position is booked late, from trade history (~3 min) | TRIGGERED → NEW (in progress). Only `FINISHED`, or the child order's real status, means filled |
| 12 (N4) | **A halt can be acknowledged while a limit entry is still being sent;** that order then rests on Binance for up to 5 min and can fill | `order_manager.py:345-360` (DB flag check, then send, with no gate shared with the halt); `kill_switch.py:94-134` (one sweep of the order book); `order_manager.py:391-425` (stale limit entries are cancelled only after the 5-min timeout, and the kill switch isn't consulted) | 🟡 MEDIUM, confirmed race (narrow window) | The check and the send aren't atomic with respect to the halt | The banner says "entries blocked, no unfilled entry orders" while one limit entry can still rest and fill → a new position after the stop | After every entry ack, re-check the kill switch and cancel at once if it's active (cancel stale entries early during a halt). Or have `halt()` take an entry gate that `submit_entry` holds across the send |
| 13 (prior #9) | Untracked-order repair edits rows and cancels orders **without the bot+coin lock**, from a broker snapshot taken *before* the DB snapshot | `order_manager.py:2479-2508`, `:2529-2584` | 🟡 MEDIUM, confirmed | Runs inside the unlocked broker sweep | It can race a fill or an edit on the same order. A row can be re-opened as NEW even when it is FILLED (`:2577-2582`, no state-machine check) | Take `self._locks.get(bot_id, symbol)` and re-read the row under it. Reopen only from EXPIRED or CANCELED |
| 14 (prior #10) | Dashboard HTTP pushes (10 s timeout) and DB price writes are awaited inside the market-data handler | `trading_engine.py:345-353`, `:361`, `:377-383`, `:1452-1453` | 🟡 MEDIUM, confirmed | Best-effort side effects in the hot path | A hung API server stalls ticks and candles. Signals go stale and are dropped. Mark prices used for exposure go stale | Fire-and-forget with a short timeout, or a background publisher queue |
| 15 (prior #11) | Algo orders don't send `workingType` (default CONTRACT_PRICE = last trade) or `priceProtect` | `binance_rest.py:448-457` | 🟡 MEDIUM, confirmed | Defaults left in place | One thin-book print can trigger a stop (SL is ON) | Use `workingType=MARK_PRICE` for stops. Consider `priceProtect=TRUE` |
| 16 (prior #12) | No handling for `listenKeyExpired`. Keepalive failures are only logged. `connected` stays True on a dead key | `binance_user_stream.py:102-109`, `:166-168` | 🟡 MEDIUM, confirmed | Missing event type | The fill stream silently stops until a reconnect. Resume's "stream connected" check can pass wrongly | On `listenKeyExpired`, or 2 failed keepalives: reconnect with a new key, alert, set `connected=False` |
| 17 (prior #13) | Webhook alerts are awaited inline and the HTTP status isn't checked, so a Discord 429 is silently lost | `core/alerting.py:30-34` | 🟡 MEDIUM, confirmed | No queue, no status check | Hot paths slow down. Alerts get lost during bursts (exactly when they matter) | Background queue, `raise_for_status`, retry with `Retry-After` |
| 18 (prior #15) | No emergency path while the DB is down (requests are DB rows; the API returns 503) | `api_server.py:3098-3119` | 🟡 MEDIUM, weakness | DB-centred control plane | Entries fail closed, but a close-all can't be requested | Document a manual Binance runbook. Optionally a localhost-only engine endpoint or signal file |
| 19 (prior #16) | Candles missed during a market-WS reconnect aren't backfilled | `binance_ws.py:94-133`; `feature_engine.py:15-28` | 🟡 MEDIUM, confirmed | Reconnect only resubscribes | Indicators silently skip bars, and the next signals run on gapped history | After a reconnect, fetch the missed closed klines (as `_warm_up` already does) |
| 20 (N5) | **Bots start un-paused with default config at engine start**, until the first `bot_status` and `bot_configs` polls succeed | `base_strategy.py:24` (`is_paused=False`); `trading_engine.py:142-165` (startup build never reads `bot_status`); `goal_hunter_strategy.py:123` (default `investment_amount=10000`). Compare the roster-reload path, which defaults to paused (`:889-892`) | 🟢 LOW, potential (the first poll normally finishes before the first candle closes) | The startup path fails open; the reload path fails closed | If the first `bot_status` read fails, Stopped bots can trade one or more candles. A bot whose config read fails trades at a $2,000 notional default (inside the risk caps) | Build strategies with `is_paused=True`, read `bot_status` and config before connecting the WS, and skip a bot whose config can't be read |
| 21 (N6) | A reduce-only rejection on a close can mark the ledger position CLOSED **with no P&L**; the real exit fill that arrives a moment later is then ignored | `order_manager.py:628-712` (auto-close when Binance shows 0), `:1792-1794` (a later fill for a CLOSED position is dropped) | 🟢 LOW, potential | A TP fill racing a manual or emergency close | Realized P&L is under-stated in the ledger and analytics. Equity-based risk is unaffected | Before auto-closing, fetch the symbol's recent trades and book them (reuse `recover_closed_position`) |
| 22 (prior #17) | CORS allows `Origin: null` with credentials. Read endpoints are unauthenticated on `0.0.0.0`. `/api/internal/*` accepts any RFC1918 client without a key. The API key is kept in `localStorage` | `api_server.py:88-101`, `:389-425`; `dependencies.py:15-21`; `.env` `API_HOST=0.0.0.0`; `supervisor.py:55` (hard-codes `0.0.0.0`) | 🟢 LOW | Convenience defaults | Anyone on the LAN can read positions and P&L, and inject fake signals, ticks or log lines into the dashboard. Writes still need the key | Bind to 127.0.0.1. Drop `"null"`. Require the key on reads and on `/internal` |
| 23 (prior #18) | Background tasks are fire-and-forget with no references or supervision | `trading_engine.py:1572-1626` | 🟢 LOW | asyncio pattern | A loop that dies isn't noticed (most have an internal try/except) | Task registry + done-callback alert. The healthcheck reports dead loops |
| 24 (prior #19) | A 418 (IP ban) is retried after 1–16 s | `binance_rest.py:54-56`, `:307-321` | 🟢 LOW | Treated the same as 429 | Requests during a ban can lengthen it | On 418: stop all calls until `Retry-After` and alert |

**Withdrawn:** prior #14 (the DB constraint exists). Fix the stale docstring at `database/models/position.py:16-19`.

---

## 4. Risk Management Audit

**Controls that exist and are enforced centrally.** Every entry goes through `OrderManager.submit_entry` → `RiskManager.validate_signal` (`risk/limits.py`). There are no other entry paths. Exits are reduce-only and deliberately bypass it.

| Limit | Where | Live value | Verified behaviour |
|---|---|---|---|
| Per-order notional | `RiskEngine.validate_order` (`limits.py:53-89`) | 5% × 20 = 100% of the day's starting equity (`.env` only) | ✓ before every entry |
| Aggregate notional ("Max Margin Utilization") | `validate_portfolio_exposure` (`:91-114`) | 0.05 × 20 = **100% of equity** (DB) | ✓ counts open + pending + untracked, under `_portfolio_lock` |
| Max concurrent positions | same | 50 (DB) | ✓ counts open + pending + untracked |
| Daily loss | `validate_account_drawdown` per entry + monitor close-all | 10% (DB) | ✓ blocks entries; ✓ requests close-all once per day |
| Exchange min notional / max qty | `get_min_notional`, `_cap_to_max_quantity` | per coin | ✓ (max-qty read failures send unchanged) |
| Leverage | `bot_configs` 1–20, pushed to Binance once a day per bot | 5x | ✓, but caps ignore it (N3) |
| BTC-weighted correlated exposure | `_check_btc_exposure` | off | ✓ when on |
| One position per coin | unique `bots.symbol` + `is_flat` + pending marker + **DB partial unique index** | n/a | ✓ |
| Hedge mode / isolated margin | `_check_account_modes` (startup + every 10 min) | n/a | ✓ blocks |
| Kill switch | in-memory flag + DB flag before every send | off | ✓ fails closed on read error (`order_manager.py:437-445`) |

**Missing limits:**
- risk per trade (N3)
- max consecutive losses
- per-strategy loss
- max open orders
- slippage limit on market closes
- margin-ratio / liquidation distance
- multi-day drawdown (#8)
- a per-trade loss bound when stop-loss is off

**Calculation notes:**
- **Equity** is Binance's cross margin balance including unrealized P&L. Fees and funding are inherently included. It fails closed. The 10 s cache means the monitor effectively samples every ~10 s.
- **The caps are notional caps, not margin.** They use a fixed 20× reference.
- **Dynamic sizing (ON)** gives each slot `0.05 × $10,861 / 50 × 5 = $54` of notional. Fifty slots fill about 25% of the aggregate cap. The headroom is real, but it isn't what the dashboard label implies.
- **Re-checks:** caps are checked only at entry. Exposure that grows with price isn't trimmed. Retries, partial fills, stop moves and restart recovery are exits or the same order, so no risk re-check applies. That's correct for reduce-only orders.
- **Concurrency:**
  - `_portfolio_lock` makes check-and-reserve atomic ✓.
  - Pending entries are reserved at signal price × quantity ✓.
  - The baseline is created first-writer-wins; a race between processes raises an `IntegrityError` and that entry is dropped (fail closed) ✓.

**Bypass paths:**
- **Entries:** none found.
- **Daily loss limit:** it can be re-based by Reset Account (N2).
- **Settings:** the fallback is looser than the UI (#7).

**Failure modes:**

| Failure | Result |
|---|---|
| DB down | Entries fail closed (the intent write fails) |
| Equity unreadable | Entries blocked; the monitor alerts after 3 misses |
| Settings row missing | **Fails open** to looser `.env` (#7) |
| Unexpected risk exception | Propagates to `_signal_worker`; the signal is dropped (closed) |

---

## 5. Emergency Stop & Kill-Switch Audit

**Activation:**
- Dashboard → `POST /api/emergency-stop` (halt) or `/api/emergency/close-all`. Both need a private-network IP **and** the API key.
- `_request_emergency` (`api_server.py:3098`) marks every bot Stopped, then `request_action` sets `kill_switch_active` and inserts the event. `pg_notify` happens in **the same commit** ✓.
- The drawdown monitor calls `request_action(CLOSE_ALL)` directly. It doesn't mark bots Stopped, but the flag still blocks entries.

**Effect timeline (verified):**
1. Commit → entries are blocked immediately via the DB flag check before every send ✓. The window is noted in #12 (N4).
2. The engine wakes via LISTEN (ms) or the 5 s poll → `_sync_kill_switch_flag` → `halt()` (`kill_switch.py:76-95`).
   - It cancels every order explicitly marked not-reduce-only, 3 attempts.
   - Limit entries are read back after cancelling, so a partial fill becomes a position with TP/SL ✓.
   - Failures are alerted ✓.
3. **Close-all** (`kill_switch.py:139-196`):
   - `halt`, then up to 60 rounds × 3 s re-reading Binance positions.
   - Tracked positions → `_flatten_position(keep_protection=True)`. TP/SL stay resting until the close fills ✓.
   - Untracked positions → reduce-only market ✓.
   - When flat: cancel leftovers and alert. Otherwise a `fail` step plus an alert ✓.
4. Steps are written to the banner ✓. **Restart while active:** the flag is synced before any signal (`trading_engine.py:1589`) and unfinished events resume ✓.
5. **Resume** (`api_server.py:3285-3313`):
   - Gated by `_resume_checks`: engine heartbeat, fill stream, reconcile < 2 min, no running action, loss under the limit.
   - Bots stay Stopped, which works as a lockdown ✓.
   - **But** Reset Account can make the loss check pass the same day (N2).

**Modes:**

| Mode | Status |
|---|---|
| Trading Halt | ✓ `halt` |
| Cancel pending entries | ✓ part of halt (window: #12) |
| Reduce exposure | ✗ none |
| Emergency liquidation | ✓ `close_all` (market, retried, verified flat) |
| System lockdown | ≈ bots Stopped + resume checks |

**Races:**
- **Entry vs halt (#12):**
  - A MARKET entry fills; halt doesn't close it.
  - A LIMIT entry that reaches the book after halt's single sweep rests until the 5-min expiry and may fill. That is the one case where the dashboard can say "stopped, no unfilled entry orders" while an entry order is live on Binance.
  - Close-all re-reads positions each round, so it catches either fill.
- **Same-key operations:** fills, reconciliation and `_flatten_position` share the per-key lock ✓.
- **Unlocked path:** the untracked-order repair (#13).
- **Guard during halt:** `guard_naked_positions` may re-arm TPs during a halt. That's protective.

**Weaknesses:**
- Engine-only executor with no unacknowledged-request alert (#6).
- No DB-down path (#18).
- Daily limit re-basable by Reset Account (#9).

---

## 6. Order Flow & Execution Audit

**Order types and endpoints:**

| Order | Endpoint | Flags |
|---|---|---|
| MARKET, LIMIT (`GTC`) | `/fapi/v1/order` | — |
| STOP_MARKET, TAKE_PROFIT_MARKET | `/fapi/v1/algoOrder` (`clientAlgoId`, `triggerPrice`) | no `workingType` (#15) |
| Exits | — | `reduceOnly=true` |

- No `positionSide` is sent; one-way mode is enforced by a check.
- Price and quantity are rounded to the nearest tick and step. The exchange-info cache never refreshes: a filter change causes rejections, which fail safe.

**Client order IDs:**
- **Entry:** `NXS_` + sha256(strategy:symbol:side:**wall-clock** 1-second bucket) (`idempotency.py:15-41`). It dedupes only same-second repeats. The real duplicate guard is the per-key lock plus the pending marker.
- **Exits:** `NXS_EXIT_{position}_{leg}[_R{n}]`.
- **Forced closes:** Binance's own IDs (`autoclose-`, `adl_autoclose`) are recognised ✓.

**State machine** (`state_machine.py`):
- PENDING_NEW → NEW / PARTIALLY_FILLED / FILLED / CANCELED / REJECTED / EXPIRED.
- Terminal states have no exits except a *reconcile-only* reopen from EXPIRED or CANCELED after a positive broker read ✓.
- Fill progress is driven by cumulative quantity ✓.

**Gaps against the target state machine:**
- No `SUBMIT_UNKNOWN` or `RECONCILE_REQUIRED` state.
- Algo `TRIGGERED` is mis-mapped (#11).
- `_cancel_and_mark` writes CANCELED without exchange confirmation of the final quantity (N1).
- The untracked repair can reopen any status (#13).

**Idempotency on timeout (Scenario C):**
- POSTs are never retried. 429, 418 and -1021 are retried only because they are refused before matching.
- An ambiguous error leaves the row `PENDING_NEW` with its marker, so no second entry can go out for that bot.
- `resolve_stale_orders` / `reconcile_broker_state` → `get_order(origClientOrderId)` settles it.
- After 3 confirmed misses with no exchange ID, the order is EXPIRED and the marker released.
- **No duplicate path was found** ✓.
- **Bracket legs:** an ambiguous failure triggers a *widened* retry under `_R{n}` while the first attempt may be live. That gives two reduce-only legs, which is harmless: the first fill cancels its siblings.

**Conditional-order modification (Scenario M):** `_update_exit_bracket` works place-then-cancel:
- The new attempt goes out under `_R{n}`.
- The DB price changes only after it's confirmed resting.
- A refused edit is recorded and the old order kept. An unknown outcome waits for reconciliation.
- Concurrent edits are serialised by the per-key lock ✓.
- **With limit TPs ON the replacement is a basic reduce-only LIMIT by design:** not an unintended order, but see #3 (wrong side) and N1 (partial fill of the old order during the cancel).

**Partial fills:**
- **Exit partials:** shrink the position and book incremental P&L from `l`/`L` ✓, *unless the order was cancelled first* (N1).
- **Entry partials:** #4.

**Synchronisation:**
- The WebSocket and REST both funnel through `_apply_execution_report` under the lock.
- Stale REST answers can't regress status ✓.
- **First divergence today:** event delivery and processing (#1, #2) and optimistic cancels (N1), not matching.

---

## 7. Capital Protection Analysis

**Allocation:**
- Base for the caps: the day's frozen equity × 20.
- Check-and-reserve is atomic ✓, so concurrent entries can't exceed the caps ✓.
- Sizing is not risk-based (N3).

**Protective orders:**
- The SL and TP are placed right after the entry-fill commit, with retry and widening. A crossed level → close at market.
- `guard_naked_positions` re-arms missing legs every 60 s, respecting `stop_loss_enabled`.
- Leftover legs are cancelled on close ✓.

**Unprotected windows:**

| Situation | Window |
|---|---|
| Normal fill → TP/SL placement | under 1 s |
| Fill bursts | seconds to minutes (#2) |
| Partly filled limit entry | up to 5 min (#4) |
| After a restart | up to 60 s, until the first guard sweep |

**Maximum loss:**
- A stop is not a guaranteed exit: STOP_MARKET slips, triggers on last price (#15), and gaps.
- **With SL on:** per-trade loss ≈ notional × ATR stop distance + slippage. There's no configured cap (N3).
- **With SL off:** no per-trade bound at all.
- With cross margin, a position draws on the whole wallet up to account-level liquidation.
- What bounds losses in practice:
  1. the 100%-of-equity notional cap (about 25% actually used under dynamic sizing at 5×);
  2. the 10% daily close-all, which needs both the monitor **and** the engine running;
  3. `max_hold_minutes` (unset).
- Fees and funding are in equity.

**Liquidation risk:**
- Not monitored: no margin-ratio or liquidation-price check.
- Account-level effective leverage is ≤1× at current settings, so near-term risk is low.
- It rises to 6× at the dashboard maximum and **10× if the settings rows go missing (#7)**.

**During failures:**

| Failure | What protects you |
|---|---|
| Engine down | SL/TP keep working at Binance; nothing else closes; engine-down alert |
| Monitor down | Entries still blocked at the loss limit by the engine; no close-all; monitor-down alert |
| DB down | No new entries; no emergency requests (#18) |
| Market WS down | No candles, so no signals; fills reconciled by REST |
| User stream down | Reconciliation books fills late (#1, #16) |

---

## 8. State, Recovery & Concurrency

**Crash points (traced):**

| Crash at | Recovery |
|---|---|
| Before submit | Signal lost (acceptable) |
| After `PENDING_NEW`, before or while sending | Row and marker re-seeded at startup (`position_store.py:89-104`); `resolve_stale_orders` settles it ✓ |
| After Binance accepts, before the ack is written | Same, via `get_order(clientOrderId)` ✓ |
| After a fill, stream event lost | Reconciliation applies it; entry → position + TP/SL ✓ |
| Between the fill commit and TP/SL placement | Guard sweep re-arms within ~60 s ✓ |
| During the commit | One transaction for order + position ✓ |
| During a close | `close_requested` persists; a missed fill is recovered from trade history ✓ |
| During close-all | Event stays `in_progress` and resumes ✓ |

**Concurrency:**
- Per-key locks on every mutation path, except #13.
- The portfolio lock covers limits.
- Singleton DB lease: 10 s heartbeat, 20 s lapse pauses *entries*, 30 s stale, exit if lost.
  - Exits, guards and reconciliation keep running during a lapse.
  - A >30 s event-loop stall could let a second engine overlap until the first notices.
  - The supervisor makes that unlikely.
- **DB-level uniqueness:** one OPEN position per bot+coin (partial unique index) ✓, and unique `client_order_id`.
- **Check-then-act gaps:**
  - #13 (unlocked repair)
  - N1 (cancel written before the final quantity is known)
  - N4 (halt vs in-flight entry)

---

## 9. Market Data & Performance

**Market WebSocket** (combined ticker + 1m kline):
- ping/pong liveness ✓
- reconnect, with an alert after 5 failures ✓
- quality guard ✓
- signals dropped when older than 20 s ✓
- warm-up replays the last 200 candles ✓
- duplicate candles are ignored ✓
- **No backfill after a reconnect** (#19).
- **The hot path does HTTP and DB writes** (#14).

**Burst behaviour:**
- All 100 bots evaluate at the same minute close.
- Signals go through one serial worker with several DB round trips and REST calls each.
- Later coins can be dropped as stale, and slots go to whichever coins are processed first.

**REST:**
- clock sync every 30 min, plus re-sync on -1021
- 429/418 handling (#24)
- business codes classified (not-found / reduce-only / would-trigger / rejected); everything else is ambiguous ✓

**API load:**
- resting orders rechecked every 300 s
- equity cache 10 s
- one bulk open-orders read (regular + algo) every 30 s

---

## 10. Security & Dashboard Observability

**Credentials:**
- `.env` is git-ignored ✓. Keys are never logged in the code read ✓.
- Live mode refuses to start without an alert webhook ✓.
- The API key is compared in constant time and fails closed when unset ✓.
- Mutating endpoints need it. Emergency, reset and restart also need a private IP ✓.
- **Unverified:** Binance key permissions (withdrawals off, IP allow-list). Check this on Binance before using real money.
- **No extra gate for switching to mainnet.** `BINANCE_TESTNET=False` is the only switch between demo and real money.

**Exposure:** see #22.

**Observability present:**
- per-process logs
- `client_order_id` in every order log line
- Discord alerts on critical paths
- three healthchecks.io checks
- dashboard banners: emergency, untracked positions and orders, ledger mismatch, account modes, engine health, exposure, refused TP/SL edits

**Observability missing:**
- structured logs or metrics
- an alert for unacknowledged emergency requests
- dead-loop reporting
- alert delivery confirmation (#17)
- a visible "dynamic sizing ON → per-entry notional $X" readout

---

## 11. Failure Simulation Results

**Test suite (executed):** see the results line at the end of this section. The suite covers parts of A, C, D, E, K and M.

**Scenarios (code-traced, none run against Binance):**

| Scenario | Traced behaviour | Gap |
|---|---|---|
| **A — Successful trade** | Entry → one-transaction position → TP/SL → exit fill closes and cancels the sibling → P&L net of fees ✓ | — |
| **B — Stop-loss** | STOP_MARKET (algo, last-price trigger) fires → fill closes → loss booked with slippage | #15; no per-trade loss cap (N3) |
| **C — API timeout** | Row stays PENDING_NEW, marker blocks re-entry, `get_order` settles it. No duplicate ✓ | — |
| **D — Crash with an open position** | DB reload, startup `resolve_stale_orders`, guard at +60 s, position check at +60 s, untracked at +120 s ✓ | Up to 60 s before legs are re-armed; bots briefly un-paused (N5) |
| **E — Triple duplicate signal** | Per-key lock + `is_flat`/pending marker → one order ✓ | — |
| **F — Fast-market gap** | LIMIT TP fills at its price or better (or not at all). SL-market slips. A crossed level at placement → market close ✓ | #15 |
| **G — Emergency stop** | DB flag blocks at once. Halt cancels resting entries. Close-all closes, retries and verifies flat ✓ | Engine must be alive (#6); in-flight limit entry (#12) |
| **H — Concurrent modifications** | Per-key lock serialises them; the `_R{n}` walk prevents id collisions ✓ | #13; N1 when the replaced order is partly filling |
| **I — Exchange disconnect** | Ambiguous results stay PENDING_NEW; the stream reconnects with a new key; reconciliation catches up ✓ | No immediate reconcile after a reconnect (#16) |
| **J — DB down during a fill** | Handler raises → **stream reconnect drops buffered events** (#1). After recovery, reconciliation books the fill (late) | #1 |
| **K — TP/SL rejected or timed out** | Retry ×4 with widening; crossed → close at market; guard re-arms; alert ✓ | — |
| **L — Signals at the limit** | Portfolio lock + reservations; daily-loss check per entry ✓ | #7 fallback; #9 re-base |
| **M — Edit a conditional to 7.900** | Place-then-cancel under `_R{n}`; DB updated only after confirmation; no stray basic order with TAKE_PROFIT_MARKET ✓ | With limit TPs ON: wrong side closes at once (#3); a partial fill of the old TP during the swap is lost (N1) |

**Test-suite result:** **613 passed**, 2 deprecation warnings, in 3 min 42 s (`pytest`, isolated `trading_db_test`, paper mode). None of the tests exercises #3 with limit TPs, the N1 cancel/partial-fill race, N2's re-base, or N4's halt window.

---

## 12. Missing Features

| Priority | Missing feature | Why it matters | Risk | Recommended implementation |
|---|---|---|---|---|
| P1 | TP/SL side validation | Typos close positions under limit TPs | Immediate loss | API + OMS check against the mark price |
| P1 | Read-back after cancelling limit exits | Partial fills dropped from the ledger | Wrong sizes, lost P&L | `get_order` → `_apply_execution_report`; book CANCELED-with-fills exits |
| P1 | Fill-event queue + worker | Removes #1 and #2 | Late or missed fills | Queue in `BinanceUserStreamClient`; per-key workers |
| P1 | Fail-closed, range-checked settings | Stops #7 | 10× exposure | Missing or out-of-range → block entries |
| P1 | Live-money guard on Reset Account | Stops #9 | Loss limit spent twice | Refuse on mainnet; keep the baseline; archive history |
| P1 | Emergency-acknowledgement watchdog | Covers #6 | No close-all on a breach | Monitor alerts at 15 s |
| P2 | Risk-per-trade sizing | Bounds each loss | Volatility-driven losses | quantity = equity × risk% ÷ stop distance |
| P2 | Position on the first partial entry fill | Protects limit entries | 5 min with no TP/SL | See #4 |
| P2 | Halt cancels in-flight entries | Closes #12 | Position after a stop | Post-ack kill-switch re-check |
| P2 | Multi-day / high-water drawdown | Bounds losing streaks | Compounding losses | `equity_peaks` + a limit |
| P2 | Reconcile after a stream reconnect + `listenKeyExpired` | Faster convergence | Delayed state | See #16 |
| P2 | Explicit mainnet gate | Prevents an accidental real-money start | Unintended live trading | Typed env flag + startup banner + capped limits |
| P3 | Margin-ratio / liquidation monitor | Cross-margin awareness | Account liquidation | Alert on account margin ratio |
| P3 | Candle backfill after a WS gap | Indicator integrity | Bad signals | Fetch missed klines |
| P3 | Max consecutive losses / per-strategy loss | Strategy kill rule | Slow bleed | Counter in the OMS |
| P3 | Background task supervision | Detect dead loops | Silent degradation | Task registry + healthcheck |

---

## 13. Production Readiness Score

| Domain | Score / 10 | Evidence / Reason |
|---|---|---|
| Strategy Implementation | 6 | Deterministic, warmed up, fee-aware targets, exits re-anchored to the real entry. Edge not proven (live test reset today). Startup fail-open (N5) |
| Risk Management | 5 | Central, atomic, counts pending and untracked, fails closed on equity. No risk-per-trade (N3), daily-only limit (#8), re-basable baseline (#9), settings fallback (#7) |
| Emergency Stop | 7 | Persistent, instant DB block, verified close-all, resume gating. Engine-only executor (#6), in-flight entry window (#12), no DB-down path |
| Entry Execution | 7 | Write-ahead, no POST retries, ambiguous outcomes settled. Partial limit entries unprotected (#4) |
| Exit Execution | 6 | Retry/widen/close-if-crossed, guard sweep, place-then-cancel. Wrong-side limit TP (#3), lost partials on cancel (N1), TRIGGERED mapping (#11), last-price triggers (#15) |
| Capital Protection | 5 | Structural notional caps and a daily close-all. No per-trade bound, a re-basable daily limit, process-dependent liquidation |
| Order Management | 7 | State machine, reconcile-reopen, two-way sweep, forced-close handling. Optimistic cancels (N1), unlocked repair (#13) |
| State & Recovery | 8 | One-transaction fills, startup reconcile, trade-history recovery, resumable emergencies, DB uniqueness |
| Concurrency | 7 | Per-key + portfolio locks, singleton lease, DB unique index. #12, #13, N1 |
| Market Data | 6 | Liveness and quality guards, warm-up. Hot-path I/O (#14), no backfill (#19) |
| Performance | 6 | Backoff and caching. Head-of-line blocking on fills (#2), serial signal burst |
| Security | 6 | Key on writes, local-only emergency. LAN reads and `/internal` injection, `null` CORS, key in localStorage, Binance key permissions unverified |
| Dashboard & Observability | 7 | Rich banners, Discord, healthchecks. No metrics, dead-loop or unacknowledged-emergency alerts; alert delivery unchecked |
| Automated Testing | 7 | Large suite on an isolated DB with incident regressions. No coverage for limit-TP wrong side, cancel/partial-fill races, or the reset re-base. No fault-injection or soak tests on demo |
| **Overall** | **6** | Good enough for demo trading. Phase 1 needed before real money |

---

## 14. Recommended Target Architecture

The current design supports incremental fixes. **No rewrite is needed.**

```
Binance user WS ──► FillQueue ──► per-(bot,coin) workers ──► OMS.apply (one txn)
                                                       └─► ProtectionManager task (TP/SL, guard)
Market WS ──► candles ──► SignalQueue ──► RiskGate (atomic reserve, risk-per-trade sizing) ──► Executor
                                                                         └─► post-ack kill-switch check
Reconciler (30 s + on every reconnect) ──► OMS.apply(allow_reopen)
Cancel path: cancel → read back final status/qty → OMS.apply   (never write CANCELED blind)
EmergencyController: DB flag + events ◄── API / Monitor
          executor = engine;  watchdog = monitor (alert ≤15 s, optional fallback flatten)
Publisher queue ──► dashboard pushes / live_prices / alerts (never awaited in hot paths)
```

**Atomicity:**
- **Must be atomic:**
  - risk check + reservation;
  - order status + position change;
  - emergency flag + request;
  - halt + entry gate.
- **Asynchronous:** TP/SL placement, alerts, dashboard pushes, reconciliation.
- **Needs exchange confirmation before state advances:**
  - position open/close (a fill);
  - a new TP/SL price (confirmed resting);
  - an order's terminal quantity after a cancel (read back);
  - "flat" after close-all (`positionRisk`).

**Order states to add:**
- `SUBMIT_UNKNOWN` (today's PENDING_NEW after an ambiguous error)
- `CANCEL_PENDING` (cancel sent, final quantity unknown)
- `RECONCILE_REQUIRED`
- Map algo `TRIGGERED` to an in-progress state.

**Risk model:**
- One leverage notion.
- Per-trade risk = equity × risk% at the stop.
- Notional caps as a secondary ceiling.
- Daily limit + high-water drawdown, both persisted and never wiped.

---

## 15. Implementation Roadmap

**Phase 1: critical safety fixes (before any real money)**
1. TP/SL side validation (#3).
2. Read back after cancelling limit exits; book CANCELED-with-fills exits (N1).
3. Fill-event queue; handler errors never close the socket; reconcile after reconnect; `listenKeyExpired` (#1, #2, #16).
4. Fail-closed, range-checked risk settings (#7).
5. Reset Account: refuse on mainnet, never delete the baseline (#9).
6. Emergency-acknowledgement watchdog (#6).
7. Position on partial limit-entry fill (#4).
8. Post-ack kill-switch check for entries (#12). Lock and status-guard the untracked repair (#13). TRIGGERED → in progress (#11).

*Acceptance:*
- A new test for each item; all existing tests green.
- A demo-account drill recorded: halt, close-all, TP edit (right side, wrong side, mid-partial-fill), limit close re-price, user-stream kill, engine kill during close-all.

*Proceed when:* every drill shows 0 ledger mismatches and 0 untracked orders.

**Phase 2: paper/demo validation (≥2 weeks, ≥200 trades)**
- Exercise partial fills, edits, restarts mid-position, stream kill, DB restart.
- *Acceptance:*
  - 0 unexplained ledger mismatches;
  - fill applied within 5 s at p95;
  - TP/SL resting within 2 s of the fill at p95;
  - no alerts lost (delivery confirmed).

**Phase 3: production reliability**
- Risk-per-trade sizing and one leverage notion (N3).
- High-water / multi-day drawdown (#8).
- Background-task supervision (#23).
- Publisher queue (#14, #17).
- Candle backfill (#19).
- Margin-ratio alert.
- `workingType=MARK_PRICE` (#15).
- Bind the API to 127.0.0.1; drop the `null` origin (#22).
- Explicit mainnet gate.
- Startup pause-until-read (N5).

**Phase 4: strategy**
- Restart the live test.
- Statistically valid comparison against the backtest: fees, slippage, limit vs market.
- No profitability claims before that.

**Phase 5: performance**
- Parallelise signal handling per coin while keeping the portfolio lock.
- Measure the burst latency at minute close.

---

## 16. Top 10 Changes to Make First

| # | Change | Components | Root cause | Expected improvement | Validation |
|---|---|---|---|---|---|
| 1 | TP/SL side validation | API, `_update_exit_bracket` | LIMIT TPs accept wrong-side prices | No accidental closes | Long/short × TP/SL × wrong side → 400, no order |
| 2 | Read back after cancelling limit exits | `_cancel_and_mark`, `_finish_exit_edit`, `_flatten_position`, `_apply_execution_report` | Blind CANCELED write | Partial exits never lost | Partial fill queued behind a TP edit → booked; CANCELED with z>0 → booked |
| 3 | Fill queue + per-message error isolation | `binance_user_stream.py`, OMS | Inline handler, socket teardown | Fills applied in seconds, none dropped | Inject a handler exception → socket stays up, later events applied |
| 4 | Fail-closed settings | `_poll_risk_limits`, `submit_entry` | `.env` fallback looser than the UI | No surprise 10× exposure | Delete the row / set 5.0 → entries blocked with a reason |
| 5 | Reset Account live-money guard | `api_server.reset_account_wipe`, reset script | Wipe re-bases the loss limit | Daily limit can't be spent twice | Mainnet → 409; baseline row survives the wipe |
| 6 | Emergency-acknowledgement watchdog | `monitor_loop.py` | Engine-only executor | You know within 15 s when close-all isn't running | Engine stopped + request → alert |
| 7 | Position on partial limit fill | `_apply_execution_report` | Positions only on terminal | Partial exposure protected | PARTIALLY_FILLED → position + TP/SL at the filled quantity |
| 8 | Post-ack kill-switch check for entries | `submit_entry` / `_place_and_track` | Check and send not atomic with halt | No entry outlives a halt | Halt between check and ack → order cancelled |
| 9 | Risk-per-trade sizing + one leverage notion | strategies, `position_rules`, `limits` | Notional-based sizing | Bounded loss per trade | Same risk % across coins with different ATR |
| 10 | Lock and status-guard the untracked repair; TRIGGERED mapping | `reconcile_broker_state`, `binance_rest` | Unlocked mutation; wrong mapping | No dropped fills, correct timing | Concurrent fill + repair test; mocked TRIGGERED stays NEW |

---

## 17. Final Audit Conclusion

| Stage | Suitable? | Conditions |
|---|---|---|
| Development & simulation | **Yes** | — |
| Paper / demo trading (current) | **Yes** | Avoid editing a TP to a price on the wrong side of the market, and avoid editing a TP while it is partly filled, until #3 and N1 are fixed |
| Limited controlled live (real money) | **Not yet** | After Phase 1 and a recorded demo drill; Binance key permissions confirmed (no withdrawals, IP allow-list) |
| Production live | **No** | Needs Phases 1–3, risk-per-trade sizing, a multi-day drawdown limit, and a written decision on cross margin with per-bot stop-loss optional |

**Unresolved issues that block real-money use:** #1–#7 and #9 (N2).

None of them threatens the demo account right now: there are no open positions, all bots are Stopped, and entries fail closed on DB and equity errors. Each can turn a routine incident into an uncontrolled or unrecorded loss once real capital is involved.
