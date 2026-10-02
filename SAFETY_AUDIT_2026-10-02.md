# Safety & Capital-Protection Audit — 2026-10-02

**Scope:** whole repository at commit `e3e355b` (master). Signal → risk → sizing → order → Binance → fill → position → exit → DB → dashboard, plus emergency stop, reconciliation, recovery, concurrency, market data, security and observability.
**Method:** I read the order path line by line: `execution/oms/*`, `execution/brokers/*`, `risk/*`, `market_data/adapters/*`, `apps/worker/{trading_engine,monitor_loop}.py`, `core/{singleton_lock,alerting,healthchecks}.py`, the relevant parts of `apps/api/api_server.py` and `database/repository.py`, plus `scripts/supervisor.py`. I compared this against the earlier `ORDER_LIFECYCLE_AUDIT.md` (2026-09-13), whose RC-1, D4, D5, D8 and D11 are now fixed in the code. I also ran read-only queries against the live database and ran the test suite.
**No code was modified.**

**Evidence labels used below:**
- **Confirmed bug**: the code itself demonstrates it.
- **Weakness**: a design that creates a demonstrable risk.
- **Potential**: plausible, but needs runtime evidence.
- **Unverified**: can't be established from the code.

**What was actually executed:**
1. The existing test suite: **613 passed** (`pytest`, isolated `trading_db_test`, paper mode).
2. Read-only SQL against the live database (results in §2).

None of the failure scenarios in §11 was run against Binance. They are traced through the code, and each one is labelled that way.

---

## 1. Executive Summary

The order-management core is **strong for a single-operator bot**, and much stronger than at the 2026-09-13 audit:
- Every order intent is written to the DB first (`PENDING_NEW`), and order-placing POSTs are never retried, so a timeout can't double-submit.
- Entry IDs are deterministic within a 1-second window, and bracket IDs are deterministic per position.
- An unknown outcome is settled by asking Binance about that exact order.
- Locks: one per bot+coin, plus a portfolio-wide lock around the check-and-reserve step for limits.
- Pending entries reserve their exposure.
- Equity checks fail closed.
- The database's emergency flag is re-read right before every entry.
- Two-way broker↔DB order reconciliation, a missing-take-profit guard, and detection of untracked positions and liquidations.
- The emergency state is persisted and resumes after a restart.

**The remaining risk is concentrated in three places:**

1. **Loss containment depends on processes, not on orders at Binance.** With stop-loss off (your stated strategy) and cross margin:
   - Nothing at the exchange limits any single position's loss.
   - What remains is the entry-time notional cap and a 10% *daily* close-all run by `monitor_loop` every 5 s and *carried out only by `trading_engine`*.
   - If the engine is down, a breach is recorded but nothing closes.
   - The daily limit resets every day at 00:00 UTC, measured from the first equity reading after midnight. There is no multi-day drawdown limit.
2. **The fill stream is fragile.** In `binance_user_stream.py`:
   - Any exception while handling a fill tears down the socket and drops whatever was buffered on it.
   - Take-profit placement and webhook alerts run *inside* the socket's read loop, so one slow fill delays every other fill.
   - Reconciliation repairs this, but minutes late. This matches the "fill arrives minutes late" incidents in the earlier audit.
3. **Limit take-profits (now ON) change the meaning of two actions:**
   - A take-profit edit typed on the wrong side of the market **closes the position immediately**. No validation exists in the UI, the API or the OMS.
   - A partly filled limit entry has **no position record and no take-profit for up to 5 minutes**.

**Observed live state, at DB time 08:24 UTC:**
- The account was reset at 08:15–08:18 UTC: two `close_all` events (source `reset_account`), then a resume.
- 0 positions, 0 open orders, all 100 Goal Hunter bots **Stopped**.
- `bot_configs` shows **leverage 5x and stop-loss ON (0.5%) for all 100 bots**, which differs from the 20x / stop-loss-off setup you described. Check this before pressing Start.
- The ledger wipe (`ledger_reset_at` 08:17 UTC) also removed the live-test trades since its 06:36 UTC start.

**Verdict:**
- **Demo/paper trading:** suitable.
- **Small, controlled real-money test:** only after the Phase 1 items in §15.
- **Production with meaningful capital:** not yet.

---

## 2. Current Architecture & Actual Execution Flow

**Four processes**, kept alive by `scripts/supervisor.py`:
- Restart with back-off.
- A Windows job object ties the children to the supervisor.
- A named mutex stops a second supervisor.
- A healthchecks.io ping.

| Process | Role | Can place orders? |
|---|---|---|
| `trading_engine` | Market-data WS, 100 strategies, OMS, user-data stream, every poller, the emergency executor | **Yes, the only one** |
| `monitor_loop` | Daily-loss check every 5 s, stale-order watchdog, anomaly scans | No (read-only REST) |
| `api_server` | Dashboard API. Writes *requests* (close, TP edit, emergency) as DB rows | No |
| `backtest_worker` | Backtests and history downloads | No |

**Source of truth:**
- **Binance** is authoritative for orders and positions. The DB ledger is reconciled to it:
  - `reconcile_broker_state` every 30 s
  - `resolve_stale_orders` every 15 s
  - the position check every 60 s
  - untracked-position detection
- **Equity** comes from Binance (`get_total_margin_balance_usd`, cached 10 s).
- The in-memory `PositionStore` is a cache, loaded from the DB at startup.

**Entry → exit path (verified in code):**
1. Closed 1m kline → `TradingEngine.handle_message` (`trading_engine.py:1427`) → `FeatureEngine.process_candle` → each strategy's `process_candle` → `SignalEvent`.
2. The signal is queued (`_enqueue_signal`, at most 1000) → `_signal_worker` (serial) → `_process_signal`:
   - dropped if its candle is >20 s old;
   - checked against the confidence gate;
   - checked against the short-positions gate.
3. `OrderManager.submit_entry` (`order_manager.py:241`), under the bot+coin lock:
   - `is_flat` (positions plus pending entries)
   - blocked-symbol and untracked-position checks
   - quantity cap
   - equity baseline and current equity (both fail closed)
   - leverage push
   - min notional
   - **under `_portfolio_lock`:** `RiskManager.validate_signal`, then the BTC exposure cap, then the idempotency key, then the `PENDING_NEW` row, then `mark_pending` (the reservation).
4. `_entry_block_reason` re-reads the DB flags. Then `_place_and_track` sends a LIMIT at the signal price (limit entries ON) or a MARKET order.
5. The fill arrives on the user-data stream → `on_execution_report` → `_apply_execution_report`. The order status and the new position commit in **one transaction**. After the commit, `_place_exit_brackets` places the TP (reduce-only LIMIT now) and the SL if enabled, with retries and widening.
6. Exit fill → `_book_exit_fill`: close the position, book P&L, cancel the sibling leg.

**Background loops (27 `create_task` calls, `trading_engine.py:1595-1626`):**
- emergency loop (LISTEN/NOTIFY plus a 5 s poll)
- reconciliations: 15 s, 30 s, 60 s
- missing-TP/SL guard: 60 s
- limit-entry expiry: 15 s
- request pollers (close, TP, SL), timeouts, trailing stops
- settings pollers
- engine health, account modes, funding fees, roster, watchlist, healthcheck

**Compared with an event-driven OMS:** the design is "a write-ahead order log plus event application plus periodic reconciliation". That's sound. The gaps:
- There is no durable inbound event queue: fills are processed inline on the socket.
- There are no explicit `UNKNOWN` or `RECONCILIATION_REQUIRED` states. A `PENDING_NEW` row plus `review_reason` plays that role.

---

## 3. Critical Bugs Found

| # | Issue | File / Line | Severity | Root Cause | Financial / Operational Impact | Recommended Fix |
|---|---|---|---|---|---|---|
| 1 | Any exception while handling a fill reconnects the user-data stream and drops events buffered on the old socket | `market_data/adapters/binance_user_stream.py:134` (handler awaited inside `try`), `:144` (generic `except` → reconnect) | 🟠 HIGH (confirmed bug) | Handler errors (DB hiccup, a bug in booking) are treated as connection errors | Fills, cancels and fees silently go missing until reconciliation (15–60 s, sometimes minutes). Positions show open after closing; the TP/SL sibling isn't cancelled promptly | Catch and log per message. Never let a handler exception close the socket. Move handling onto an internal queue (see #2). Trigger a reconciliation after every reconnect |
| 2 | Fill handling is head-of-line blocking: entry-fill handling places TP/SL legs (up to 4 attempts × REST timeout) and awaits webhooks *inside* the socket read loop, under a lock | `order_manager.py:1086` (`_place_exit_brackets` in `after_commit`), `:968`. Called from `binance_user_stream.py:134`. `core/alerting.py:31` (5 s webhook, awaited) | 🟠 HIGH (confirmed design bug) | One reader, synchronous side effects | When many entries fill at once (100 bots on the same 1m close) or Binance is rate-limiting, later fills wait seconds to minutes. Positions run without a TP for longer. This matches the delayed-fill incidents (ORDER_LIFECYCLE_AUDIT §1b) | The read loop puts events on an `asyncio.Queue`. Workers apply them per bot+coin. TP/SL placement and alerts become separate tasks |
| 3 | Take-profit edit with limit TPs ON: a price on the wrong side of the market becomes a marketable reduce-only LIMIT and **closes the position at once** | No side check in the UI (`react-dashboard-light.html:3918`), the API (`api_server.py:305`, `gt=0` only) or `_update_exit_bracket` (`order_manager.py:1545`) | 🟠 HIGH (confirmed) | `TAKE_PROFIT_MARKET` used to reject this (-2021); LIMIT doesn't | A typo (7.90 instead of 8.90 on a long) realises a loss immediately instead of moving the target | Validate on the API and in the OMS: long TP > mark, short TP < mark (and the reverse for SL). Give a clear message |
| 4 | A partly filled LIMIT entry has no position, no TP (and no SL if enabled) until the order is terminal (≤5 min timeout) | `order_manager.py:969-980` (the comment still says "Entries are all MARKET orders") | 🟠 HIGH when stop-loss is on, 🟡 MEDIUM otherwise (confirmed) | Positions are created only on FILLED, or on a terminal status with a filled quantity | Real exposure with no protective orders and no row in the position ledger for up to 5 min. It does count toward the reservation | Open the position on the first partial fill, place TP/SL for the filled quantity, then resize on later fills (or cancel the remainder) |
| 5 | Close-all (manual or drawdown) can only be carried out by `trading_engine`. Nothing alerts if a request sits unacknowledged | `risk/emergency_events.py` (request only), `trading_engine.py:445` (only executor), `monitor_loop.py` (read-only client) | 🟠 HIGH (weakness) | Separation of duties with no fallback | If the engine is hung or crashed during a breach, nothing closes. The only defence is the engine-down alert plus you acting on Binance by hand | The monitor watches `emergency_events`: a request not acknowledged within 15 s gets a CRITICAL alert, and optionally a minimal reduce-only flatten fallback from the monitor |
| 6 | Unsafe fallback limits: if the `system_settings` rows are missing, the engine uses `.env` `MAX_AGGREGATE_NOTIONAL_PCT=0.50` → 10× equity in notional, beyond the dashboard's own maximum of 30% (6×) | `core/config/settings.py` (0.50), `trading_engine.py:738-785` (overrides only when a row exists), `api_server.py:268` (`le=0.30`) | 🟠 HIGH (confirmed) | Two sources of truth with different ranges | After a DB reset or a missing row, the account can take 10× the intended exposure, with no stop-loss | Treat missing settings as "block entries" (fail closed), or default to the most conservative dashboard value. Range-check the .env values at startup |
| 7 | The daily-loss limit is per UTC day only. Its baseline is the first equity reading after 00:00 UTC, including open unrealized losses. No cumulative or max-drawdown limit | `repository.py:605` `get_or_create_daily_baseline`; `monitor_loop.py` `_check_global_drawdown` | 🟠 HIGH (weakness) | Day-scoped design | Crossing midnight at −9% resets to a fresh 10%. Consecutive losing days compound with no stop | Add a peak-to-trough (high-water mark) limit and/or a rolling 7-day limit. Optionally set the baseline from the previous day's close |
| 8 | Binance algo `TRIGGERED` is mapped to `FILLED` | `binance_rest.py:562`, `:610` | 🟡 MEDIUM (confirmed) | TRIGGERED means "the child market order was created", not "filled" | The order goes terminal before price and quantity are known. The position is left open and later booked from trade history after ~3 min of mismatch | Map TRIGGERED → NEW (in progress). Only `FINISHED` (or the child order's real status) means filled |
| 9 | Untracked-order repair edits order rows and cancels orders **without the bot+coin lock** | `order_manager.py:2508`, `:2529` | 🟡 MEDIUM (confirmed) | It runs inside the unlocked broker sweep | It can race a fill for the same order. The fill is rejected as out-of-order, then repaired by the next reconcile (delayed P&L, an extra alert) | Take `self._locks.get(bot_id, symbol)` inside `_repair_untracked_exit_order` |
| 10 | Dashboard HTTP pushes (10 s timeout) and DB price writes are awaited inside the market-data handler | `trading_engine.py:361`, `:386-399`, `:1452-1453` | 🟡 MEDIUM (confirmed) | Best-effort side effects in the hot path | A hung API server stalls ticks and candles. Signals go stale and are dropped. Mark prices used for exposure go stale | Fire-and-forget with a short timeout (create the task, timeout ≤0.5 s), or a background publisher queue |
| 11 | Algo (conditional) orders don't send `workingType` (default `CONTRACT_PRICE` = last trade) or `priceProtect` | `binance_rest.py:448-457` | 🟡 MEDIUM (confirmed) | Defaults left in place | On thin demo books a single print can trigger a stop or TP-market. Relevant to SL legs and to TP legs when limit TPs are off | Use `workingType=MARK_PRICE` for stops and consider `priceProtect=TRUE` |
| 12 | No handling for `listenKeyExpired`. Keepalive failures are only logged. `connected` can stay `True` on a dead key, so the Resume check can pass wrongly | `binance_user_stream.py:104-109`, `:186-188` | 🟡 MEDIUM (confirmed) | Missing event type | The fill stream silently stops until a reconnect. Reconciliation covers it, late | On `listenKeyExpired` (or 2 failed keepalives): reconnect with a new key, alert, set `connected=False` |
| 13 | Webhook alerts are awaited inline (5 s) and a Discord HTTP 429 is silently dropped (no status check) | `core/alerting.py:31-34` | 🟡 MEDIUM | "Fire-and-forget" isn't implemented | Hot paths slow down. Alerts get lost during bursts | Background queue, check the status, retry with `Retry-After` |
| 14 | No DB constraint for one OPEN position per bot+coin | `database/models/position.py` | 🟡 MEDIUM (weakness) | Uniqueness is enforced only in memory and by the per-key lock | A duplicate would overwrite silently in `PositionStore` and go untracked | Partial unique index `(bot_id, symbol) WHERE status='OPEN'` |
| 15 | No emergency path while the DB is down (requests are DB rows; the API returns 503) | `api_server.py:3098-3119` | 🟡 MEDIUM (weakness) | DB-centred control plane | Entries fail closed, but a close-all can't be requested | Document a manual runbook. Optionally an engine-local signal: a file or HTTP endpoint on localhost |
| 16 | Candles missed during a market-WS reconnect aren't backfilled | `market_data/adapters/binance_ws.py:97-133` | 🟡 MEDIUM | Reconnect resubscribes only | Indicator windows silently skip bars, so the next signals run on gapped history | After a reconnect, fetch the missed closed klines (as `_warm_up` does) |
| 17 | CORS allows `Origin: null` with credentials. Read endpoints are unauthenticated on `0.0.0.0`. The API key is kept in `localStorage` | `api_server.py:88-101`, `.env` `API_HOST=0.0.0.0`, `supervisor.py` (`--host 0.0.0.0`), UI line 104 | 🟢 LOW | Convenience defaults | Anyone on the LAN (or a sandboxed iframe) can read positions and P&L. Writes still need the key | Bind to 127.0.0.1 unless LAN access is needed. Drop `"null"`. Require the key on reads |
| 18 | 27 background tasks are started fire-and-forget with no references or supervision | `trading_engine.py:1595-1626` | 🟢 LOW | asyncio pattern | A loop that exits unexpectedly isn't noticed (most have an internal try/except) | Keep a task set. A done-callback logs and alerts. The healthcheck reports dead loops |
| 19 | A 418 (IP ban) is retried after 1, 2, 4, 8 and 16 s | `binance_rest.py:54-56`, `:289-303` | 🟢 LOW | Treated the same as 429 | Requests during a ban can lengthen it (the ban you hit earlier) | On 418, stop all calls until `Retry-After` and alert |

---

## 4. Risk Management Audit

**Controls that exist and are enforced centrally** (`OrderManager.submit_entry` → `RiskManager.validate_signal`, `risk/limits.py`). Every entry goes through this one path. Exits are reduce-only and deliberately bypass it.

| Limit | Where | Live value | Verified behaviour |
|---|---|---|---|
| Per-order notional | `RiskEngine.validate_order` | 5% × 20 = 100% of the day's starting equity (.env, not editable) | ✓ checked before every entry |
| Aggregate notional ("Max Margin Utilization") | `validate_portfolio_exposure` | 0.05 × 20 = **100% of equity** (DB) | ✓ counts open + pending + untracked (`committed_notional`), under `_portfolio_lock` |
| Max concurrent positions | same | 50 (DB) | ✓ counts open + pending + untracked |
| Daily loss | `validate_account_drawdown` (per entry) + `monitor_loop` close-all | 10% (DB) | ✓ blocks entries; ✓ requests a close-all once per day |
| Exchange min notional / max qty | `get_min_notional`, `_cap_to_max_quantity` | per symbol | ✓ |
| Leverage | bot_configs 1–20, pushed to Binance once a day per bot | 5x now | ✓ (the caps use a fixed 20× reference, by design) |
| BTC-weighted correlated exposure | `_check_btc_exposure` | **off** | ✓ when on |
| One position per coin | unique `bots.symbol` + `is_flat` + pending marker | n/a | ✓ |
| Hedge mode / isolated margin | `_check_account_modes` (startup + 10 min) | n/a | ✓ blocks |
| Kill switch | in-memory flag + DB flag re-read before every send | off | ✓ fails closed if the flag can't be read |

**Missing limits:** max consecutive losses, per-strategy loss, max open orders, slippage limit on market entries and closes, margin-ratio / liquidation-distance monitoring, multi-day drawdown (#7), and a per-trade max loss without a stop-loss (§7).

**Calculation notes:**
- **Equity** is Binance's cross margin balance including unrealized P&L. Fees and funding are inherently included.
  - It fails closed (`EquityUnavailableError` blocks entries).
  - The 10 s cache means the daily check effectively runs about every 10 s, not every 5 s.
  - Margin assets with no USDT mark are left out, which is conservative.
- **The caps are notional caps, not true margin.** The label "Max Margin Utilization 5%" is actually 5% × 20 = 100% of equity in *notional* across all positions. With cross margin, a 10% adverse move across the book costs about 10% of equity, whatever per-bot leverage is set.
- **The caps are checked only at entry.** Exposure that grows afterwards through price moves isn't trimmed. That's typical, but worth knowing.
- **Concurrency:**
  - `_portfolio_lock` makes check-and-reserve atomic across bots ✓.
  - Pending entries are reserved at signal price × quantity ✓.
  - The baseline is created first-writer-wins; a race between processes raises an IntegrityError, which drops that entry (fail closed) ✓.

**Bypass paths:**
- None found for entries.
- `close_untracked_position` and `_flatten_position` send reduce-only orders without risk checks, which is correct.

**Failure modes:**

| Failure | Result |
|---|---|
| DB down | Entries fail closed (the intent write fails). |
| Equity unreadable | Entries blocked. The monitor alerts after 3 failures. |
| Settings row missing | **Fails open to looser .env values** (#6). |
| Risk exception other than `RiskViolationError` | Propagates to `_signal_worker` and the signal is dropped (closed). The PENDING_NEW row can't exist without a marker: the row is written inside the try, then immediately marked. |

---

## 5. Emergency Stop & Kill-Switch Audit

**Activation:**
- Dashboard → `POST /api/emergency-stop` (halt) or `/api/emergency/close-all`. Both require a local IP **and** the API key.
- `_request_emergency` marks every bot Stopped. Then `request_action` sets `system_flags.kill_switch_active` and adds an `emergency_events` row. The `pg_notify` happens in **the same commit** ✓.
- The drawdown monitor calls `request_action(CLOSE_ALL)` directly. It does not mark bots Stopped.

**Effect timeline (verified):**
1. Commit → entries blocked immediately in the DB. `_entry_block_reason` re-reads the flag before every send, even if the engine hasn't heard yet ✓.
2. The engine wakes via LISTEN (ms) or the 5 s poll → `_sync_kill_switch_flag` → `kill_switch.halt()`.
   - It cancels every non-reduce-only order from both books, 3 attempts.
   - A limit entry is read back after cancelling, so a partial fill becomes a position ✓.
   - Failures are alerted.
3. **Close-all:**
   - `halt`, then for up to 60 rounds × 3 s, read Binance positions.
   - Tracked positions → `_flatten_position(keep_protection=True)`. TP/SL stay resting until the close fills ✓.
   - Untracked positions → reduce-only market close ✓.
   - When flat, cancel leftovers and alert. If incomplete, a fail step plus an alert ✓.
4. Step results are written for the banner ✓. **Restart while active:** the flag is re-synced before any signal is processed, and unfinished events are resumed ✓.
5. **Resume:**
   - Gated by `_resume_checks`: engine heartbeat, fill stream, recent reconcile, no running actions, under the daily limit ✓.
   - Bots stay Stopped, which effectively acts as a lockdown ✓.

**Modes:**

| Mode | Status |
|---|---|
| Trading Halt | ✓ `halt` |
| Cancel pending entries | ✓ part of halt |
| Reduce exposure | ✗ none |
| Emergency liquidation | ✓ `close_all` (market, retried, verified against Binance) |
| System lockdown | ≈ bots Stopped + resume checks |

**Races:**
- An entry that passed `_entry_block_reason` just before the commit can still reach Binance. A MARKET entry would fill (halt doesn't close positions); a resting LIMIT is cancelled by halt's sweep only if it's already resting when the sweep reads the book. Close-all's loop re-reads positions, so it catches the fill. (🟢 LOW, accepted.)
- WebSocket fills and reconciliation share the per-key lock with `_flatten_position` ✓.
- `guard_naked_positions` can re-arm TPs during a halt. That's protective, so it's fine.

**Weaknesses:**
- **#5:** only the engine can execute a close-all, and there's no "unacknowledged" alert.
- **#15:** no emergency path while the DB is down.
- **Dashboard truthfulness:** the banner shows *requested / in progress / steps*, not "stopped" before the engine confirms ✓. No condition was found where the UI says "stopped" while entries can still be sent, because the DB flag is checked before every send.

---

## 6. Order Flow & Execution Audit

**Order types and endpoints:**

| Order | Endpoint | Time-in-force / flags |
|---|---|---|
| MARKET / LIMIT | `/fapi/v1/order` | LIMIT is `GTC` |
| STOP_MARKET / TAKE_PROFIT_MARKET | `/fapi/v1/algoOrder` (`clientAlgoId`, `triggerPrice`) | — |
| Exit orders | — | `reduceOnly=true` |

- No `positionSide` is sent; one-way mode is enforced by a check.
- Prices and quantities are rounded to tick/step size.

**Client order IDs:**
- Entry: `NXS_` + sha256(strategy:symbol:side:1-second bucket).
- Exits: `NXS_EXIT_{position}_{leg}[_R{n}]`, from deterministic families.
- Binance's own forced-close IDs (`autoclose-`, `adl_autoclose`) are recognised ✓.

**State machine** (`state_machine.py`):
- PENDING_NEW → NEW / PARTIALLY_FILLED / FILLED / CANCELED / REJECTED / EXPIRED.
- Terminal states have no exits except a *reconcile-only* reopen from EXPIRED/CANCELED, made only after a positive broker read ✓.
- Same-status repeats only backfill the fee.
- Fill progress is driven by cumulative quantity (`is_new_partial_progress`) ✓.

Compared with the target state machine:
- `PENDING_NEW` effectively serves as both "Submission Unknown" and "Submitted".
- There is no explicit `RECONCILIATION_REQUIRED` state; `review_reason` plays that role.
- Algo `TRIGGERED` is mis-mapped (#8).

**Idempotency on timeout (Scenario C):**
- Order POSTs are never retried. A 429/418 is retried *before* reaching the matching engine, which is safe.
- An ambiguous error leaves the row `PENDING_NEW` and keeps the pending marker, so no second entry can go out for that bot.
- `resolve_stale_orders` / `reconcile_broker_state` → `get_order(origClientOrderId)` resolves it.
- After 3 confirmed misses and no exchange ID, the order is EXPIRED and the marker released.
- **No duplicate path was found** ✓.
- Cancels: `OrderNotFoundError` is treated as cancelled. Other errors leave the row open, to be retried by reconciliation ✓.

**Conditional-order modification (Scenario M):** `_update_exit_bracket` works place-then-cancel:
- The new attempt goes out under `_R{n}`.
- The DB price changes only after it's confirmed resting (`_finish_exit_edit`), then every other live order of that leg is cancelled.
- A refused edit is recorded and the old order kept. An unknown outcome waits for reconciliation.
- Concurrent edits are serialised by the per-key lock, and the newest attempt is found by walking `_R{n}` ✓.
- **With limit TPs ON, the replacement is a basic reduce-only LIMIT order by design.** It's not a stray order, but see #3 for wrong-side prices.
- An edit made after switching TP type replaces a TAKE_PROFIT_MARKET with a LIMIT, silently.

**Partial fills:**
- Exit partials shrink the position and book incremental P&L using Binance's `l`/`L` fields ✓.
- Entry partials: see #4.
- The sibling TP keeps its original quantity after a partial exit. It's reduce-only, so that's harmless.

**Synchronisation:**
- The WebSocket and REST both funnel into `_apply_execution_report` under the lock.
- Stale REST answers can't regress status, because the state machine rejects backwards moves and the ack path won't overwrite a status beyond NEW ✓.
- First divergence today: delivery and processing of stream events (#1, #2), not matching.

---

## 7. Capital Protection Analysis

- **Allocation:**
  - The day's frozen starting equity × 20 is the base for the caps.
  - Dynamic sizing splits the aggregate budget evenly across slots.
  - Check-and-reserve is atomic ✓.
  - Two concurrent entries can't exceed the cap ✓.
- **Protective orders:**
  - The TP is placed right after the entry-fill commit, with retry and widening.
  - "Would trigger immediately" → close at market.
  - `guard_naked_positions` re-arms missing legs every 60 s, respecting `stop_loss_enabled`.
  - Leftover legs are cancelled when a position closes ✓.
  - **Unprotected window:** from the fill to TP placement. Normally under 1 s, longer under #2. Up to 5 min for partly filled limit entries (#4). Up to 60 s after a restart, until the first guard sweep.
- **Maximum loss:**
  - A stop is not a guaranteed exit (STOP_MARKET slips; gaps).
  - **With stop-loss disabled there is no per-trade loss bound at all.**
  - With cross margin, a position doesn't liquidate at its "own" margin. It draws on the whole wallet until account-level liquidation.
  - What bounds losses in practice:
    1. the 100%-of-equity notional cap (so a −10% move across the book is about −10% of equity);
    2. the 10% daily close-all, which runs only while the monitor **and** the engine are up;
    3. `max_hold_minutes` (unset).
  - Fees and funding are included in equity.
- **Liquidation risk:** not monitored. No margin-ratio or liquidation-price check. Account-level effective leverage is about 1× at current settings, so near-term liquidation risk is low. It rises to 6× at the dashboard maximum and to **10× if the settings rows go missing (#6)**.
- **During failures:**

| Failure | What protects you |
|---|---|
| Engine down | TPs keep working at Binance; nothing else closes |
| Monitor down | Entries are still blocked at the loss limit, but no close-all happens; an alert is sent |
| DB down | No new entries; no emergency requests |
| WebSocket down | No new candles, so no signals; fills are caught by REST reconciliation |

---

## 8. State, Recovery & Concurrency

**Crash points (traced):**

| Crash at | Recovery |
|---|---|
| Before submit | Signal lost (acceptable). No row. |
| After `PENDING_NEW`, before/while sending | The row and its marker are re-seeded at startup. `resolve_stale_orders` settles it with Binance ✓ |
| After Binance accepted, before the ack was written | Same, via `get_order(clientOrderId)` ✓ |
| After a partial / full fill, stream event lost | Reconciliation applies it. Entry → position opened, TP placed ✓ |
| Between the fill commit and TP placement | Guard sweep re-arms within about 60 s of restart ✓ |
| During the DB commit | Order status and position are one transaction ✓ |
| During close | Close request persists (`close_requested`). A missed fill is recovered from trade history (`recover_closed_position`) ✓ |
| During close-all | The event stays `in_progress` and is resumed after restart ✓ |

**Concurrency:**
- Per-key reentrant locks are used on every mutation path, except #9.
- The portfolio lock covers the limits.
- The singleton DB lease (10 s heartbeat, 30 s stale) pauses entries on lapse and exits if the lease is lost ✓.
- Supervisor mutex ✓.
- **Check-then-act gaps:** #9 (untracked repair unlocked); position uniqueness enforced only in memory (#14).
- Event dedupe relies on status and cumulative quantity; no event IDs are stored. Fine for Binance semantics.

---

## 9. Market Data & Performance

- **Market WebSocket** (combined ticker + 1m kline for 100 coins + watchlist):
  - ping/pong liveness ✓
  - reconnect with alerts after 5 failures ✓
  - quality guard on ticks and candles ✓
  - signals dropped when older than 20 s ✓
  - **no candle backfill after a reconnect** (#16)
  - hot path does HTTP and DB writes (#10)
- **Burst behaviour:** all 100 bots evaluate at the same minute close. Signals go through one serial worker, each with several DB round trips and REST calls. Later coins in a burst can be dropped as stale. Slots go to whichever coins are processed first.
- **REST:**
  - clock sync every 30 min
  - re-sync on -1021
  - 429/418 handling (#19)
  - business codes classified into not-found / reduce-only / would-trigger / rejected
  - everything else stays ambiguous ✓ — this is the right posture
- **API load:**
  - resting orders are rechecked every 300 s
  - equity cache 10 s
  - one bulk open-orders read every 30 s
  - beta tracker only while the cap is on ✓

---

## 10. Security & Dashboard Observability

- **Credentials:**
  - `.env` is git-ignored ✓.
  - Keys are never logged in the code read ✓.
  - Live mode refuses to start without an alert webhook ✓.
  - The API key is compared in constant time ✓.
  - Mutating endpoints need it; emergency and system endpoints also need a local IP ✓.
  - **Unverified:** Binance key permissions (withdrawals off, IP allow-list). Check this in Binance before using real money.
- **Exposure:** see #17.
- **Observability:**
  - Per-process log files (50 MB rotation).
  - `client_order_id` appears in every order log line.
  - Discord alerts for every critical path.
  - Three healthchecks.io checks.
  - Dashboard banners for: emergency, untracked positions and orders, ledger mismatch, account modes, engine health, exposure.
  - Missing: structured JSON logs or metrics, an alert for unacknowledged emergency requests, reporting of dead background loops.

---

## 11. Failure Simulation Results

Every scenario is code-traced. **None was run against Binance in this audit.** Existing unit tests cover parts of A, C, D, E, K and M (613 passing).

| Scenario | Traced behaviour | Gap |
|---|---|---|
| **A — Successful trade** | Entry → one-transaction position → TP → exit fill closes and cancels the sibling → P&L net of fees ✓ | — |
| **B — Stop-loss** | When enabled: STOP_MARKET on the algo book. The fill closes and books a loss with slippage. Disabled (your setup): no exit except TP, manual, timeout or close-all | No per-trade bound |
| **C — API timeout** | Row stays PENDING_NEW, marker blocks re-entry, `get_order` settles it. No duplicate ✓ | — |
| **D — Crash with an open position** | DB reload, `resolve_stale_orders` at startup, guard sweep at +60 s, position check at +60 s, untracked check at +120 s ✓ | Up to 60 s before missing legs are re-armed |
| **E — Triple duplicate signal** | Same 1 s ID → duplicate suppressed. Otherwise the per-key lock plus `is_flat`/pending marker blocks it ✓ | — |
| **F — Fast-market gap** | TP LIMIT fills at its price or better (or not at all). TP-market/SL-market slip. A crossed trigger at placement → market close ✓ | Last-price triggers (#11) |
| **G — Emergency stop** | DB flag blocks instantly. Halt cancels entries. Close-all closes with retries and verifies flat ✓ | Engine must be alive (#5) |
| **H — Concurrent modifications** | Per-key lock serialises them. `_R{n}` walk prevents collisions ✓ | #9 |
| **I — Exchange disconnect** | Ambiguous results stay PENDING_NEW; stream reconnects with a new key; reconciliation catches up ✓ | No immediate reconcile on reconnect (#12) |
| **J — DB down during a fill** | Handler raises → **stream reconnect drops buffered events** (#1). After the DB returns, reconciliation books the fill ✓ (late) | #1 |
| **K — TP/SL rejected or timed out** | Retry ×4 with widening. Crossed → close at market. Guard sweep re-arms. Alert ✓ | — |
| **L — Signals at the limit** | Portfolio lock + reservations; daily-loss check per entry ✓ | Settings fallback (#6) |
| **M — Edit a conditional to 7.900** | Place-then-cancel under `_R{n}`; DB updated only after confirmation ✓ | Limit TP + wrong side closes the position (#3) |

---

## 12. Missing Features

| Priority | Missing feature | Why it matters | Risk | Recommended implementation |
|---|---|---|---|---|
| P1 | TP/SL side validation | Typos close positions under limit TPs | Immediate loss | API and OMS check against the mark price |
| P1 | Fill-event queue + worker | Removes #1 and #2 | Late or missed fills | Queue in `BinanceUserStreamClient`; per-key workers |
| P1 | Fail-closed settings | Stops #6 | 10× exposure | Missing rows block entries |
| P1 | Emergency-acknowledgement watchdog | Covers #5 | No liquidation on breach | Monitor alerts after 15 s with no acknowledgement |
| P2 | Multi-day / high-water drawdown | Bounds losing streaks | Compounding losses | `equity_peaks` table plus a limit |
| P2 | Position on the first partial entry fill | Protection for limit entries | 5 min with no TP/SL | See #4 |
| P2 | Partial unique index for open positions | DB-level guarantee | Silent duplicates | Migration |
| P2 | Reconcile after stream reconnect + `listenKeyExpired` | Faster convergence | Delayed state | See #12 |
| P3 | Margin-ratio / liquidation monitor | Cross-margin awareness | Account liquidation | Alert on `/fapi/v2/account` margin ratio |
| P3 | Candle backfill after a WS gap | Indicator integrity | Bad signals | Fetch missed klines |
| P3 | Max consecutive losses / per-strategy loss | Strategy kill rule | Slow bleed | A counter in the OMS |
| P3 | Background task supervision | Detect dead loops | Silent degradation | Task registry plus healthcheck |

---

## 13. Production Readiness Score

| Domain | Score / 10 | Evidence / Reason |
|---|---|---|
| Strategy Implementation | 6 | Deterministic, warm-up, fee-aware targets, re-anchored exits. Edge not proven (live test reset today) |
| Risk Management | 6 | Central, atomic, fails closed, counts pending and untracked. Daily-only loss limit (#7), settings fallback (#6), no liquidation monitor |
| Emergency Stop | 7 | Persistent, instant DB block, verified close-all, resume gating. Engine-only executor (#5), no DB-down path |
| Entry Execution | 8 | Write-ahead, no POST retries, deterministic IDs, limit/market, quantity caps. Partial limit entries (#4) |
| Exit Execution | 7 | Retry/widen/close-if-crossed, guard sweep, place-then-cancel edits. #3, #8, #11 |
| Capital Protection | 5 | Good structural caps. With stop-loss off, no per-trade bound; liquidation depends on live processes |
| Order Management | 8 | State machine, reconcile-reopen, two-way sweep, forced-close handling |
| State & Recovery | 8 | One-transaction fills, startup reconcile, trade-history recovery, resumable emergencies |
| Concurrency | 7 | Per-key + portfolio locks, singleton lease. #9, #14 |
| Market Data | 6 | Liveness and quality guards. Hot-path I/O (#10), no backfill (#16), burst serialisation |
| Performance | 6 | Backoff and caching are good. Head-of-line blocking on fills (#2) |
| Security | 6 | Key on writes, local-only emergency. LAN-readable, `null` CORS origin, key in localStorage, Binance key permissions unverified |
| Dashboard & Observability | 7 | Rich banners, Discord, healthchecks. No metrics, no dead-loop or unacknowledged-emergency alerts |
| Automated Testing | 7 | 613 tests on an isolated DB, many regression tests for live incidents. No fault-injection or soak tests against the Binance demo account |
| **Overall** | **6.5** | Good enough for demo trading. Phase 1 needed before real money |

---

## 14. Recommended Target Architecture

The current design is incremental-friendly. **No rewrite is needed.**

```
Binance WS (fills) ──► FillQueue ──► per-(bot,symbol) workers ──► OMS.apply (txn)
                                                         └─► ProtectionManager task (TP/SL, guard)
Market WS ──► candles ──► SignalQueue ──► RiskGate (atomic reserve) ──► Executor
Reconciler (30 s + on every reconnect) ──► OMS.apply(allow_reopen)
EmergencyController: DB flag + events  ◄── API / Monitor
          ▲ executor = engine; watchdog = monitor (alert ≤15 s, optional fallback flatten)
Publisher queue ──► dashboard pushes / live_prices / alerts (never awaited in hot paths)
```

- **Must be atomic:** risk check + reservation; order status + position change; emergency flag + request.
- **Asynchronous:** TP/SL placement, alerts, dashboard pushes, reconciliation.
- **Needs exchange confirmation before state advances:** position open/close (a fill), new TP/SL price (resting confirmed), "flat" after close-all (positionRisk).
- **Order states to add:** `SUBMIT_UNKNOWN` (today's PENDING_NEW after an ambiguous error) and `RECONCILE_REQUIRED`. Map algo `TRIGGERED` to an in-progress state.

---

## 15. Implementation Roadmap

**Phase 1: critical safety fixes (before any real money)**
1. TP/SL side validation (#3).
2. Fill-event queue; handler exceptions never close the socket; reconcile after reconnect; `listenKeyExpired` (#1, #2, #12).
3. Fail-closed risk settings (#6).
4. Emergency-acknowledgement watchdog in the monitor (#5).
5. Open a position on a partial limit-entry fill (#4).
6. Lock `_repair_untracked_exit_order` (#9); map `TRIGGERED` → in progress (#8).

*Acceptance:* new tests for each, plus all existing tests green. A demo-account drill of halt, close-all and a TP edit, with the result recorded.

**Phase 2: paper/demo validation (≥2 weeks, ≥200 trades)**
- Exercise partial fills, edits, restarts mid-position, user-stream kill, DB restart.
- *Acceptance:* 0 unexplained ledger mismatches, 0 untracked orders, every fill applied within 5 s at the 95th percentile.

**Phase 3: production reliability**
- High-water / multi-day drawdown (#7).
- Partial unique index (#14).
- Background-task supervision (#18).
- Publisher queue (#10, #13).
- Candle backfill (#16).
- Margin-ratio alert.

**Phase 4: strategy**
- Restart the live test (reset today).
- Statistically valid comparison against the backtest #15/#16 setup; slippage before vs after limit orders.

**Phase 5: performance**
- Parallelise signal handling per coin, keeping the portfolio lock.
- Measure the burst latency at minute close.

---

## 16. Top 10 Changes to Make First

| # | Change | Components | Root cause | Expected improvement | Validation |
|---|---|---|---|---|---|
| 1 | TP/SL side validation | API, `_update_exit_bracket` | LIMIT TPs accept wrong-side prices | No accidental closes | Unit: long/short × TP/SL × wrong side → 400, no order |
| 2 | Fill queue + per-message error isolation | `binance_user_stream.py`, OMS | Inline handler, socket teardown | Fills applied in seconds, none dropped | Inject a handler exception → socket stays up, later events applied |
| 3 | Fail-closed settings | `_poll_risk_limits`, `submit_entry` | .env fallback looser than the UI | No surprise 10× exposure | Delete the row → entries blocked with a reason |
| 4 | Emergency-acknowledgement watchdog | `monitor_loop.py` | Engine-only executor | You know within 15 s when close-all isn't running | Engine stopped + request → alert |
| 5 | Position on partial limit fill | `_apply_execution_report` | Positions only on terminal | Partial exposure protected | PARTIALLY_FILLED → position + TP at the filled quantity |
| 6 | High-water drawdown limit | monitor, repository | Daily reset only | Bounded losing streaks | Simulated 3-day decline trips the limit |
| 7 | Lock untracked repair | `reconcile_broker_state` | Unlocked mutation | No dropped fills | Concurrent fill + repair test |
| 8 | Algo TRIGGERED mapping | `binance_rest.get_order/get_open_orders` | Wrong mapping | Correct P&L timing | Mocked TRIGGERED → stays NEW |
| 9 | Non-blocking dashboard pushes and alerts | engine, alerting | Hot-path awaits | Market data never stalls | Hung API → candles still processed |
| 10 | `workingType=MARK_PRICE` for stops | `binance_rest.place_order` | Last-price triggers | Fewer wick triggers | Request-params unit test |

---

## 17. Final Audit Conclusion

| Stage | Suitable? | Conditions |
|---|---|---|
| Development & simulation | **Yes** | — |
| Paper / demo trading (current) | **Yes** | Confirm the bot_configs after today's reset (5x, stop-loss ON) match your intent |
| Limited controlled live (real money) | **Not yet** | After Phase 1 items 1–5, and a recorded demo drill of halt / close-all / edits |
| Production live | **No** | Needs Phase 1–3 plus a multi-day drawdown limit, and a written decision on running without a per-trade stop-loss under cross margin |

**Unresolved issues that block real-money use:** #1–#6.

None of them threatens the demo account right now: there are no open positions, all bots are Stopped, and entries fail closed on DB and equity errors. But each one can turn a routine incident into an uncontrolled loss once real capital is involved.
