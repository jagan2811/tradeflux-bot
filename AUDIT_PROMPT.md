# Nexus Console — Reusable System Audit Prompt

Give this whole file to an AI coding agent that has the repository open.

**When to use it:**
- **Full audit:** periodically, at least monthly.
- **Change audit:** after any new feature, architecture change, dependency upgrade or change to live settings.
- **Incident audit:** after any unexplained loss, ledger mismatch, missed fill or outage.

The agent picks the mode in §2. Sections 3–9 apply to every mode. A change audit narrows the scope but never skips the invariants (§4) or the regression list (§8).

---

## 1. Role and objective

Act together as:
- a senior quantitative developer
- a Binance Futures API specialist
- a backend/database engineer
- a risk-management engineer
- an application-security engineer
- a site reliability engineer

**Objective:** find bugs, security vulnerabilities, architectural weaknesses, reliability gaps and financial risks across the whole system. Then decide, with evidence, whether it is secure, robust, reliable and resilient enough to trade in production.

**Priority order when findings compete:**
1. capital protection
2. order correctness and uniqueness
3. emergency control
4. state consistency (Binance ↔ DB ↔ memory)
5. security
6. recovery and fault tolerance
7. observability
8. performance
9. maintainability

---

## 2. Audit mode

State the mode at the top of the report.

| Mode | Scope | Required inputs |
|---|---|---|
| **Full** | Every area in §5 | Repository at HEAD |
| **Change** | Files in the diff **plus everything that calls them or that they call**, traced to the order path | `git diff <last-audited-commit>..HEAD` (read the last audited commit from the newest `SAFETY_AUDIT_*.md`) |
| **Incident** | The failing path end to end, plus §4 and §8 | Incident time window, symbols, order/position IDs, the relevant `logs/*.log` lines |

**In change mode:**
- List every changed file.
- For each one, name the invariants in §4 it can affect.
- Re-verify those invariants through the real callers. Don't trust the diff in isolation: most regressions in this project came from a correct-looking change on one path that broke an assumption on another.

---

## 3. Rules of engagement (non-negotiable)

1. **Do not modify code, configuration, the database or the exchange during the audit.**
   - No migrations, no restarts, no settings writes, no orders.
   - Present the report and wait for explicit authorization before fixing anything.
2. **Allowed verification:**
   - Read any file.
   - `git log`, `git diff`, `git blame`.
   - Run the test suite. It uses the isolated `trading_db_test` and paper mode, and `tests/conftest.py` refuses the live DB.
   - Run **read-only** `SELECT`s against the live database, through a script in the scratchpad, never a shell one-liner that could write.
3. **Never call Binance endpoints in bulk.**
   - The demo account (`demo-fapi.binance.com`) shares its IP with the live engine.
   - Bulk public calls caused an HTTP 418 IP ban that hit live trading.
   - At most a handful of signed read calls, and only if a finding can't be settled any other way. Ask first.
4. **Never print, log, paste or quote secrets:**
   - `INTERNAL_API_KEY`, `BINANCE_API_KEY` / `SECRET`, `ALERT_WEBHOOK_URL`, `HEALTHCHECK_*_URL`, `DB_PASSWORD`.
   - Report only *whether* each is set and *where* it is read. Never type a key into the browser UI.
5. **Don't change Windows or Binance account settings.** Report a problem; never "fix" it on the account.
6. **Respect deliberate owner decisions, and still report their consequences.**
   - Running with stop-loss disabled and using only a fraction of margin at high leverage is the owner's strategy.
   - Describe the resulting exposure factually. Don't classify the choice itself as a bug, and don't recommend reversing it unless asked.
7. **Evidence or it didn't happen.** Never invent behaviour, logs, test results or "verified" claims. Label every finding (§6).
8. **Trace before concluding.**
   - Before calling code unused, wrong or safe, find all its callers, background tasks, event handlers and DB interactions (`grep` the symbol across `apps/ execution/ risk/ market_data/ database/ core/ monitoring/ backtest/ scripts/`).
9. **Root causes, not symptoms.** A fix proposal that leaves the root cause in place must say so.

---

## 4. System map and invariants to verify

### 4.1 Components (confirm they're still accurate; report drift)

| Process / layer | Key files | Owns |
|---|---|---|
| Supervisor | `scripts/supervisor.py` | Restarts children, job object, mutex, healthcheck ping |
| Trading engine | `apps/worker/trading_engine.py` | Market WS, strategies, signal queue, all pollers, **the only order-placing process**, emergency executor |
| OMS | `execution/oms/order_manager.py`, `position_store.py`, `state_machine.py`, `idempotency.py`, `locks.py`, `recovery.py` | All order and position mutation |
| Brokers | `execution/brokers/binance_rest.py`, `live_broker.py`, `paper_broker.py`, `base.py`, `factory.py` | REST transport, algo vs regular books, error classification |
| Fill stream | `market_data/adapters/binance_user_stream.py` | ORDER_TRADE_UPDATE → `ExecutionReportEvent` |
| Market data | `market_data/adapters/binance_ws.py`, `binance_klines.py`, `market_data/ingestion/*` | Ticks, candles, warm-up, quality guard |
| Risk | `risk/limits.py`, `risk_manager.py`, `kill_switch.py`, `emergency_events.py`, `exposure_rules.py`, `beta_tracker.py`, `position_rules.py` | Entry limits, emergency stop, correlated exposure, sizing and exit math |
| Monitor | `apps/worker/monitor_loop.py`, `monitoring/*` | Daily-loss close-all request, stale-order watchdog, anomaly scans |
| API | `apps/api/api_server.py`, `backtest_api.py`, `dependencies.py` | Dashboard endpoints, auth, request rows |
| Frontend | `apps/frontend/react-dashboard-light.html`, `assets/coins/*` | Controls and displays |
| Database | `database/models/*`, `repository.py`, `migrations/versions/*`, `connection.py` | Ledger, settings, flags, events |
| Core | `core/config/settings.py`, `alerting.py`, `healthchecks.py`, `singleton_lock.py`, `time_utils.py`, `exceptions.py` | Config, alerts, liveness, locking, UTC time |
| Backtester | `backtest/*` | Must never touch live trading or hammer Binance |

### 4.2 Safety invariants

For each invariant, give one of **HOLDS / VIOLATED / PARTIAL / UNVERIFIABLE**, with file:line evidence.

**Orders and positions**
1. No order reaches Binance without a durable DB row written first (`PENDING_NEW`).
2. Order-placing and order-cancelling requests are never retried blindly. An ambiguous outcome is settled only by querying that exact client order ID.
3. At most one open position and one pending entry per bot+coin. One bot per coin (`bots.symbol` unique). Nothing can create a second entry while an earlier one is unresolved.
4. A position is opened or closed only from a confirmed fill. The order status and the position change commit in one transaction.
5. Every mutation for a bot+coin happens under that key's lock. Portfolio limits are checked and reserved atomically across all bots.
6. Terminal order states are reopened only by reconciliation after a positive broker read.
7. Every resting order on Binance has a matching open DB row, or is surfaced as untracked. Every open DB order exists on Binance, or is resolved.
8. Every open position has its expected protective legs (TP; SL only when `stop_loss_enabled`), re-armed by the guard sweep if one goes missing.
9. Exit orders are reduce-only. Entries are never reduce-only.

**Risk**

10. Every entry passes `RiskManager.validate_signal` + the BTC exposure cap + `_entry_block_reason`. There is no other path that opens exposure.
11. Equity used for any limit comes from Binance in live mode and fails closed when unreadable.
12. Missing or invalid risk settings fail **closed**, never looser than the dashboard's allowed range.
13. The daily-loss breach blocks entries in the engine and requests a close-all, even if one process is down.

**Emergency**

14. The emergency flag is committed to the DB with the request, re-read before every entry, and survives restarts.
15. Halt never cancels protective orders. Close-all keeps protection until Binance confirms the account flat.
16. An emergency request that isn't acknowledged is noticed and alerted.

**Security and environment**

17. Every mutating endpoint requires the API key. Emergency and system endpoints also require a local address.
18. No secret is committed, logged or returned by any endpoint.
19. Tests can never touch the live DB, the live exchange or the alert webhook.
20. Only one engine and one monitor can run at once. A lapsed lease pauses entries.

Add new invariants when new features introduce new guarantees, and record them in the report so the next audit inherits them.

---

## 5. Audit checklist by area

For each area: find what exists, trace it, test it mentally against the failure cases, and record findings. Skip nothing silently. If an area doesn't apply, say why.

### 5.1 Exchange integration (Binance Futures)
- Signing, timestamp offset and resync on -1021, `recvWindow`, timeouts.
- Rate limits: 429/418 handling, Retry-After, ban behaviour, request weight per loop. Count calls per minute at the current bot count.
- Error-code classification:
  - not found (-2013/-2011)
  - reduce-only rejected (-2022)
  - would trigger (-2021)
  - rejected list
  - everything else stays ambiguous
  - Check new codes the system now sees in the logs.
- Regular vs algo (conditional) books: placement, cancel, get, open-orders merge, status mapping (`TRIGGERED`, `FINISHED`, `EXPIRED`).
- Order parameters:
  - tick/step rounding (direction!)
  - min notional after rounding
  - max quantity
  - `timeInForce`, `reduceOnly`, `workingType`, `priceProtect`
  - no `positionSide` (one-way mode)
- User-data stream: listen-key create/keepalive/expiry, `listenKeyExpired`, reconnect, buffered-event loss, handler exceptions, ordering, duplicates, `ACCOUNT_UPDATE` handling.
- Account modes: hedge mode, margin type, leverage sync, multi-asset equity valuation.

### 5.2 Order execution and OMS
- Full lifecycle for each type in use: MARKET entry, LIMIT entry (+ timeout cancel), LIMIT TP, TAKE_PROFIT_MARKET, STOP_MARKET, manual market/limit close, timeout close, kill-switch close, untracked close, recovered close.
- State machine: every allowed and forbidden transition; repeats; partial-progress detection; ack-vs-stream races; stale REST overwriting newer state.
- Idempotency: entry key bucketing, exit-ID families (`_R{n}`), duplicate suppression, behaviour when a timeout happens at each step.
- Partial fills: entries (limit), exits, partial-then-cancel, fees accumulated across partials, protective quantities.
- Modify flows (TP/SL edit, trailing stop): place-then-cancel, price-side validation, behaviour when the TP type changed in between, concurrent edits.
- Sibling cancellation, leftover cleanup, forced liquidation/ADL handling, recovery from trade history.

### 5.3 Risk management and capital protection
- Inventory every limit: value, source (.env / DB / code), allowed range, fallback, where it's enforced, whether it's live-adjustable.
- Exposure math: notional vs margin, the fixed reference leverage, dynamic sizing, committed exposure (open + pending + untracked), the BTC-weighted cap.
- Daily loss: day boundary (UTC), baseline creation race, unrealized P&L/fees/funding included, behaviour across midnight, multi-day drawdown, survival across restarts.
- Worst-case loss per trade, per coin, per day, for the portfolio — given the current stop-loss configuration, cross margin and slippage. Quantify with the live settings from §7.
- Liquidation and margin-ratio awareness; positions opened outside the bot.
- Failure behaviour: risk service error, DB down, stale equity, simultaneous signals at the limit — fail closed or fail open?

### 5.4 Emergency stop
- Activation paths (UI, API, monitor), persistence, delivery (LISTEN plus poll), acknowledgement, step reporting, resume gating, restart behaviour.
- Exactly what each action does on the exchange: block, cancel entries, keep or cancel protection, close, verify flat.
- Races with signals, in-flight orders, fills, reconciliation, restarts.
- Behaviour when the engine is down, Binance is down, the DB is down, a cancel fails, or a close fails.

### 5.5 State, database and recovery
- Transactions and atomicity, unique constraints (orders; one open position per bot+coin), foreign keys, indexes for the hot queries.
- Migrations: applied, reversible, consistent with the models (`alembic current` vs heads, read-only).
- Crash at each point: before send, during send, after accept, after partial, after full fill, before/during commit, during TP/SL placement, during close, during reconciliation, during close-all. Give the recovery for each.
- Startup ordering: ledger load, emergency flag, account modes, reconcile, warm-up — before the first signal.
- Data retention and growth: signals, candles, logs, backtest tables.

### 5.6 Concurrency
- Every check-then-act sequence; every mutation path's lock; reentrancy; lock hold times that include network calls.
- Head-of-line blocking (fills, market data, signals); serial queues during minute-close bursts.
- Background tasks: references kept? exceptions contained? dead-loop detection?
- Multiple instances: singleton lease, supervisor mutex, a manual run beside the supervisor.

### 5.7 Market data and strategies
- WebSocket liveness, reconnect, resubscribe, candle backfill after gaps, quality guard, stale-signal drop, timestamp handling (naive UTC everywhere — check new code for `.timestamp()` on naive datetimes or `date.today()`).
- Warm-up correctness (no phantom state), confidence gate, short gate, sizing rounding, exit re-anchoring after the fill.
- Strategies never mutate position state and never place orders directly.
- Backtester parity with live rules (`risk/position_rules.py`, `exposure_rules.py`) and isolation from live trading.

### 5.8 API and security
- Authentication on every mutating route (list any without `verify_api_key`), local-only routes, read routes that leak sensitive data.
- Input validation: ranges, price sides, enum values, symbol validation, SQL built from strings (any f-string SQL with user input?), path handling.
- CORS (`null` origin, credentials), bind address, TLS (if exposed beyond localhost), `reload=True` in production.
- Secrets: `.env` git-ignored, `.env.example` free of real values, no secrets in logs, exceptions, alerts or API responses, the API key's storage in the browser.
- Dependencies: pinned versions in `requirements.txt`, known CVEs (`pip-audit` if available — report if not run), CDN scripts in the frontend (pinned versions, SRI).
- Binance key permissions (withdrawals off, IP allow-list): mark **UNVERIFIED** unless the owner confirms.

### 5.9 Frontend
- Does every displayed number say where it comes from and how fresh it is (live, cached, DB)? Are failures shown, not hidden?
- Destructive controls: confirmation, clear result, failure visibility (emergency banner steps, close and edit errors).
- Client-side validation matches the server's; no action depends only on client checks.
- XSS: user-entered text (notes, bot names, symbols) rendered safely; no `dangerouslySetInnerHTML` with user data.
- Polling load on the API at the default refresh rates.

### 5.10 Infrastructure and operations
- Supervisor restart policy, back-off, orphan prevention, scheduled-task install, behaviour on PC sleep/reboot.
- Healthchecks: what each check proves, gaps (dead loops, unacknowledged emergencies).
- Alerting: delivery failures, rate limits (Discord 429), alerts awaited in hot paths, alert fatigue.
- Logs: rotation, disk growth, sensitive content, correlation by client order ID.
- Database: backups, restore procedure, disk space, connection pool limits.
- Runbooks: Binance down, DB down, engine crash loop, IP ban, account reset.

### 5.11 Testing
- Run the suite. Report the pass/fail count and duration.
- Map tests to the invariants in §4. List invariants with **no** test.
- Missing categories: fault injection (exceptions in handlers, timeouts at each step), concurrency, restart/recovery, partial fills, emergency drills, soak tests.

---

## 6. Evidence, labels and severity

**Each finding must include:**
- ID
- title
- **label**
- severity
- likelihood
- file:line(s)
- execution path (caller → callee)
- root cause
- trigger conditions
- financial/operational impact
- recommended permanent fix
- tests that would prove the fix

**Labels:**
- **Confirmed bug:** the code demonstrates it (quote the lines).
- **Weakness:** the design creates a demonstrable risk.
- **Potential:** plausible; state what runtime evidence would confirm it.
- **Unverified:** can't be established from the available code or data.

**Severity:**
- 🔴 **CRITICAL:** can cause uncontrolled loss, duplicate or unintended orders, a failed emergency stop, or exposure of secrets/control.
- 🟠 **HIGH:** substantial exposure, a recovery gap, or a security weakness under realistic conditions.
- 🟡 **MEDIUM:** meaningful reliability, operability or correctness weakness with bounded impact.
- 🟢 **LOW:** limited impact, hardening, or a maintainability issue.

**Likelihood:** Frequent / Occasional / Rare / Theoretical.

**Validate before reporting:**
- Re-read the code path once more.
- Check for a guard elsewhere (lock, re-check, reconciliation) that already neutralises the issue.
- Check whether a test covers it.
- Downgrade or drop findings that don't survive. Say how many were dropped.

---

## 7. Live-state snapshot (read-only)

Record, with a timestamp, without printing secrets:
- `system_settings` and `system_flags` (excluding URL/key rows).
- Open positions (count, notional); open orders by leg/type/status.
- Bot count, strategy mix, status counts; leverage and `stop_loss_enabled` distribution in `bot_configs`.
- Today's equity baseline; the last 5 `emergency_events`; `untracked_positions`; `engine_health` freshness; `process_heartbeats` ages.
- Recent anomalies: `review_reason` frequencies over 7 days; ledger mismatch / untracked-order alerts in the logs over 7 days.
- Which `.env` keys are **set** (yes/no only), plus the non-secret values: `TRADING_MODE`, `BINANCE_TESTNET`, `API_HOST`, the risk defaults.

Point out any mismatch between the live state and what the owner has said the strategy is.

---

## 8. Regression list — re-verify every audit

Mark each item *Still fixed / Regressed / Still open*. Add every new confirmed finding to this list once it's fixed.

From `ORDER_LIFECYCLE_AUDIT.md` (2026-09-13):
- RC-1: two-way broker↔DB reconciliation
- RC-2: conditional-order identity
- D4/D5: place-then-cancel edits and closes
- D8: pending-entry marker
- D11: bracket retry + guard sweep
- algo-book open orders included
- rate limit never read as "not found"

From `SAFETY_AUDIT_2026-10-02.md`:

| # | Item |
|---|---|
| 1 | Fill-stream handler exceptions reconnect the socket and drop events |
| 2 | Fill-handling head-of-line blocking (TP/SL placement and alerts inline) |
| 3 | No TP/SL price-side validation (limit TPs close immediately) |
| 4 | Partial limit entries have no position or TP until terminal |
| 5 | Close-all executable only by the engine; no unacknowledged-request alert |
| 6 | Risk settings fall back to looser `.env` values |
| 7 | Daily-only loss limit; no multi-day drawdown |
| 8 | Algo `TRIGGERED` mapped to `FILLED` |
| 9 | Untracked-order repair without the bot+coin lock |
| 10 | Dashboard pushes awaited in the market-data handler |
| 11 | No `workingType=MARK_PRICE` / `priceProtect` on algo orders |
| 12 | `listenKeyExpired` unhandled |
| 13 | Alerts awaited inline; Discord 429 dropped |
| 14 | No unique index for open positions |
| 15 | No emergency path while the DB is down |
| 16 | No candle backfill after a WS gap |
| 17 | `null` CORS origin, LAN-readable reads, key in localStorage |
| 18 | Unsupervised background tasks |
| 19 | 418 retried during bans |

---

## 9. Failure scenarios

Trace each through the real code and state:
- initial state
- trigger
- actual path (file:line)
- expected vs actual behaviour
- exposure
- recovery
- required fix

Mark **TESTED** only if you actually ran it (unit test or approved demo drill). Otherwise mark **TRACED**.

| ID | Scenario |
|---|---|
| A | Successful trade end to end, P&L and fees reconciled |
| B | Stop-loss exit (when enabled) / no-stop-loss adverse move (when disabled) |
| C | Binance accepts an entry; the response times out |
| D | Engine crash with open positions and resting TPs |
| E | Same signal three times within one second, and across candles |
| F | Price gaps through TP/SL; thin book; wick on last price |
| G | Emergency halt and close-all with several positions and pending limit entries |
| H | Concurrent edit + fill + reconciliation on one position |
| I | Binance unreachable mid-execution, then back |
| J | DB unavailable while a fill arrives |
| K | Protective order rejected / times out after entry |
| L | Many signals at the minute close near the exposure or daily-loss limit |
| M | Edit a resting TP of a filled position to 7.900 (both TP types; both price sides) |
| N | User-data stream silently dead (expired listen key) for 30 minutes |
| O | Account reset / settings rows missing at startup |
| P | Two engine instances started at once (manual + supervisor) |
| Q | API server hung while the market moves |

---

## 10. Report format

Save the report as `SAFETY_AUDIT_<YYYY-MM-DD>.md` in the repository root. Don't commit it unless the owner asks. Use exactly these sections:

1. **Header:** mode, commit audited, previous audited commit, date, what was executed (tests, queries) vs only traced.
2. **Executive summary:** overall health, top risks, verdict in one paragraph.
3. **Live-state snapshot** (§7).
4. **Architecture & execution flow:** confirmed map, drift since the last audit, source of truth for orders/positions/balances/exposure.
5. **Invariant results** (§4.2): table of invariant → result → evidence.
6. **Findings:** table sorted by severity (ID | title | label | severity | likelihood | file:line | impact | fix), then one detailed entry per finding (§6 fields).
7. **Area reports:**
   - exchange integration
   - OMS
   - risk & capital
   - emergency stop
   - state & recovery
   - concurrency
   - market data & strategies
   - API & security
   - frontend
   - infrastructure
   - testing
8. **Regression list results** (§8).
9. **Failure scenarios** (§9).
10. **Missing capabilities:** priority | capability | why | risk | implementation.
11. **Readiness scores (0–10) with evidence:**
    - strategy
    - risk
    - emergency stop
    - entry execution
    - exit execution
    - capital protection
    - order management
    - state & recovery
    - concurrency
    - market data
    - performance
    - security
    - dashboard & observability
    - testing
    - infrastructure
    - overall
    - Plus the change since the last audit.
12. **Top 10 actions:** ranked by capital risk × likelihood × dependency, each with affected components, root cause, fix, safety gain, validation test and acceptance criterion.
13. **Roadmap:**
    - Phase 1: critical safety
    - Phase 2: demo validation
    - Phase 3: reliability
    - Phase 4: strategy
    - Phase 5: performance
    - Each with entry/exit criteria.
14. **Verdict:** suitable for development / demo trading / limited real-money test / production — yes or no each, with the blocking findings listed by ID.

**Verdict gates.** Never approve production while any of these is true:
- any 🔴 finding is open;
- any of invariants 1–16 is VIOLATED or UNVERIFIABLE;
- the emergency stop hasn't been drill-tested on the demo account since the last change to `risk/`, `execution/` or `trading_engine.py`.

---

## 11. Final instruction

Analyse the complete system first. Validate each finding, assess severity, then write the report. Change nothing. End by listing the findings you recommend fixing first, and wait for the owner's explicit go-ahead.
