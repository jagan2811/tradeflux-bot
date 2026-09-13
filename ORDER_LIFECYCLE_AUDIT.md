# Order Lifecycle & Synchronization Audit

**Scope:** full order placement / management / reconciliation workflow, live mode (`TRADING_MODE=live`, Binance Futures **Demo/Testnet**).
**Mandate:** find the *actual* recurring root cause of "conditional orders present on Binance but missing from the app" and of DB↔Binance drift — no code changes yet.
**Method:** every file in the order path read in full and traced line-by-line (`execution/oms/*`, `execution/brokers/*`, `market_data/adapters/binance_user_stream.py`, `apps/worker/trading_engine.py`, `apps/worker/monitor_loop.py`, `database/repository.py`, `database/models/{execution,position}.py`, `apps/api/api_server.py`, `risk/*`, plus the two manual repair scripts in `scripts/`).

---

## 1. Executive Summary

The order-management system is **entry-capable and heavily patched but structurally non-self-correcting.** The design has a solid intent (write-ahead intent rows, a single `OrderManager` mutation point, an idempotency key generator, a state machine, a per-fill callback shared by paper and live). But it rests on one unsound premise:

> **The database is treated as the authoritative record of *which orders exist*, and the exchange is only ever consulted about orders the DB already knows AND still considers open.**

Binance is the real source of truth. Because the app never reads Binance's *own* list of open orders/positions to correct the DB, the reconciliation is **one-directional (DB → broker)** and every terminal DB state is **permanent and unrevisitable**. The consequence: **any** code path that wrongly marks a still-resting conditional order `EXPIRED`/`CANCELED` deletes it from the dashboard *forever*, while it keeps resting on Binance — and nothing in the system can ever detect or undo that.

This is precisely why the bug "keeps coming back after every fix." The git history shows a long series of real, correct fixes — each one closes *one specific way* an order gets wrongly terminalized (rate-limit misread → EXPIRED `c414c6b`/`243a802`; single-miss → EXPIRED `30b845b`; self-cancel during flatten; reduce-only retry storm `ccae2d3`; leverage desync `6b99ae2`; entry-fill-processed-twice `reopen_naked_bchusdc_position.py`). But none of them added the one thing that makes the *class* of failure self-healing: an **authoritative broker→DB reconciliation** plus a **first-class relational order model**. So the next remaining (or newly introduced) wrong-terminalization path reproduces the identical symptom, and you're back to hand-running `scripts/reopen_naked_*.py`.

**Overall health:** the happy path works; the failure and concurrency paths are a patchwork. Reliability in the sense you asked for (deterministic, recoverable, idempotent, consistently synced) is **not currently achievable** without the two structural changes in §10.

---

## 1a. Empirical Verification — Live Testnet Capture (2026-09-13, `demo-fapi.binance.com`)

A staged live capture was run against the running testnet account to settle the questions the static read could not. **No behavior was changed; three ~$5 self-cleaning probe orders were placed on isolated symbols (ADAUSDT/SOLUSDT) and cleaned up to flat.** Results:

- **RC‑1 CONFIRMED, live.** `GET /fapi/v1/openAlgoOrders` returned **23 open conditional orders** on Binance. **8 of them have no row at all in `order_executions`** (`ABSENT_FROM_DB`): `NXS_EXIT_1336_TP` (ASTER), `1205_SL` (ZEC), `1101_TP` (ETC), `1086_TP` (HYPE), `968_SL2` (FET), `961_SL` (ASTER), `953_TP` (SUI), `951_TP` (ETC). These are orphaned conditional orders the app cannot see, manage, or clean up. `/fapi/v1/openAlgoOrders` — the one call that would surface them — **is never used anywhere in the codebase.** One orphan (`NXS_EXIT_1086_TP`, HYPE BUY reduce-only) can actually reduce the *live* tracked position 1527 (HYPE SHORT) when it triggers, and that fill would be dropped as "unknown client_order_id."
- **3 of 9 open positions are running with NO stop-loss** (naked downside): **pos 1538 (ALGOUSDT), 1539 (HBARUSDC), 1546 (ETCUSDT).** For all three, the entry filled, the SL leg (`NXS_EXIT_{pos}_SL`) is `EXPIRED` (`dead_check_count=3`, `review_reason='stale: broker has no record of this order'`) ~75s after creation, and the TP leg is still `NEW`. The SL placement failed (never rested on Binance — the SL sits just below entry, so a normal post-entry downtick trips Binance's `-2021 "would immediately trigger"`), reconciliation confirmed not-found and marked it `EXPIRED`, and **nothing ever retried it.** See **D11** below — this is the most dangerous live finding.
- **D1 DISPROVEN (good news).** A controlled conditional trigger→fill on SOLUSDT produced an `ORDER_TRADE_UPDATE` with `clientOrderId == the original clientAlgoId` (`CAP_TP_...`), `X=FILLED`, correct `ap`/`z`. So **live conditional fills ARE matched** by the OMS; the assumption in `binance_rest.py:366-368` is correct. (Nuance: the fill is reported with `origType=MARKET`, not `STOP_MARKET`, but the code keys on `clientOrderId`, not type, so matching still works.)
- **D3 downgraded to LOW.** Post-trigger, `get_order` found the triggered order on the **regular** book (`/fapi/v1/order` by `origClientOrderId`) with real `avgPrice`/`executedQty` — so the zero-price-PnL path is only reachable if that regular-book lookup itself fails and the algo-book fallback returns `actualPrice="0"`. Real, but rare.
- **Asymmetry flag:** conditional close history is `STOP_MARKET FILLED: 18` / `TAKE_PROFIT_MARKET CANCELED: 18` / **`TAKE_PROFIT_MARKET FILLED: 0`**. Zero recorded TP fills across the account's history is suspicious and worth a dedicated look (positions appear to close via SL or MARKET, essentially never via a resting TP).

**Net:** the recurring problem is **not** a dropped-fill/matching bug (D1) — it is **RC‑1** (no reconciliation of Binance's conditional book, in either direction) plus **D11** (a failed bracket leg is never retried and a half-protected position is never detected). The 8 orphans and the 3 naked positions are the two faces of the same missing capability.

---

## 1b. Second Live Confirmation (2026-09-13, real trading load) — D1 delivery reliability is an ACTIVE issue, and a first version of S-1 is now implemented

Several hours after §1a, the live engine (now trading for real across 15 bots) produced a repeating pattern in its own logs, seven times over ~3.5 hours:

1. A bracket order (SL or TP) genuinely fills on Binance.
2. The position stays `OPEN` in the DB/PositionStore because the fill's `ORDER_TRADE_UPDATE` was never applied via the live user-data-stream path (confirmed: `[POSITION CLOSED]` never appears at fill time; only later via `[RECONCILE] ... was NEW in DB but broker reports FILLED`).
3. `_poll_position_reconciliation` (the 60s ledger check) fires a `CRITICAL [LEDGER MISMATCH] ... Needs manual review` alert — sometimes **repeatedly, every 60s for 1–4.3 minutes** (e.g. pos 1632 XMRUSDT: 5 consecutive alerts over ~4.3 minutes) — before the separate, REST-polling `resolve_stale_orders()` loop eventually discovers and applies the real terminal status.

Every one of the seven incidents self-resolved with correct final PnL; nothing went naked or duplicated. This **revises §1a's D1 downgrade**: the single isolated capture there proved the *matching logic* (fill → `clientAlgoId`) is correct, but it had the user-data-stream to itself. Under real concurrent multi-bot load, fill delivery via that single account-wide stream is evidently **not fully reliable** — some fills are missed or delayed, and only the slower REST-based reconciliation catches them, several minutes late. **D1 is reclassified from "disproven" to "confirmed active, recurring roughly every ~30 minutes across the fleet."**

### Fixes implemented (2026-09-13)

**1. Grace period on `_poll_position_reconciliation`** (`apps/worker/trading_engine.py`) — a mismatch must now persist across `settings.POSITION_MISMATCH_ALERT_AFTER_CHECKS` (default 3, ~3 minutes) consecutive 60s checks before escalating to `CRITICAL` + `send_alert`; below that it logs at `WARNING` with a visible grace counter. The comparison and streak bookkeeping were extracted into pure, unit-tested functions (`_compute_position_mismatches`, `_update_mismatch_streaks`) so the threshold logic doesn't require constructing a full engine to test.

**2. First version of S-1, the bidirectional reconciler** (`execution/oms/order_manager.py: reconcile_broker_state()`, `execution/brokers/binance_rest.py: get_open_orders()`):
- `get_open_orders()` now merges the regular book (`/fapi/v1/openOrders`) with the algo/conditional book (`/fapi/v1/openAlgoOrders`) — the exact call that was never made anywhere in this codebase before, and the direct fix for the 8 invisible orphans in §1a.
- `OrderManager.reconcile_broker_state()`, run every `settings.BROKER_RECONCILE_INTERVAL_SECONDS` (default 30s) via a new `_periodic_broker_reconciliation` task, does two things:
  - **Direction 1** (closes the gap this section is about): any order the DB still considers open but the broker's current open-order list no longer shows is resolved **immediately** via the same per-order logic `resolve_stale_orders()` uses (extracted into a shared `_reconcile_one_order` helper so both callers share one tested state-machine path) — instead of waiting for that loop's own age-gated/backoff cadence. A freshly-created order (younger than 10s) is excluded, since it may simply not have reached the broker yet.
  - **Direction 2** (closes the 8-orphans gap directly): any order resting on the broker with no matching open DB row at all is surfaced via a `CRITICAL` alert and a new `untracked_broker_orders_detected` system flag — not yet auto-repaired (reconstructing it correctly needs to know which bot/position/leg it belongs to, which an untracked order doesn't carry; that's S-2's relational-model work, still open).
- This is a **first version**, not the full S-1/S-2 from §10 — it detects and, for Direction 1, actively repairs; Direction 2 is detect-and-surface only. The full relational order model (parent/child/leg columns, matching by any identifier) remains open work.

**Caution learned while building this:** `reconcile_broker_state()` deliberately queries every non-terminal order account-wide (correct for production, where it must see the whole account). Testing it directly against this test suite's shared, non-isolated database (see `tests/conftest.py`) without scoping caused exactly the failure mode this whole document describes: an early, unscoped version of the new tests reconciled *other real bots'* live orders against the test's own stubbed broker, which knew nothing about them, and wrongly `EXPIRED` 6 real, still-resting bracket orders belonging to the actual running engine. Caught immediately via a live Binance check (all 6 were still genuinely `NEW`) and repaired by hand; the tests were fixed with a `scoped_broker_reconciliation` fixture that scopes `TradingRepository.get_open_orders` to the test's own `bot_id=999` rows. Left here because it's a real demonstration of D2/RC-1's exact failure shape, caught in the act while fixing it.

---

## 2. Root Cause(s)

### RC-1 (Primary, architectural): Reconciliation is one-directional and terminal states are a trap.

- The **only** order-reconciliation routine is `OrderManager.resolve_stale_orders()` (`execution/oms/order_manager.py:909`). It iterates orders returned by `TradingRepository.get_orders_needing_reconciliation()` (`database/repository.py:142`), whose filter is `status IN (PENDING_NEW, NEW, PARTIALLY_FILLED)` (`repository.py:177-179`). For each, it asks the broker about *that specific order* via `get_order()`.
- There is **no routine anywhere in the running system** that lists Binance's actual open orders and compares them to the DB. Proof: `broker.get_open_orders()` exists (`execution/brokers/binance_rest.py:474`, `live_broker.py:74`) but is called **only** by the two manual repair scripts (`scripts/reset_local_state_after_exchange_reset.py:68`, `scripts/reopen_naked_bchusdc_position.py`) — never by `trading_engine.py`, `monitor_loop.py`, or `order_manager.py`. (`grep` for `get_open_orders`/`get_positions` confirms this.)
- `_poll_position_reconciliation()` (`trading_engine.py:465`) compares *position quantities* only, and only **raises an alert flag** — it never repairs orders or positions.
- The state machine (`execution/oms/state_machine.py:34-46`) makes `FILLED/CANCELED/REJECTED/EXPIRED` terminal with **no** outgoing transitions, and the reconciliation query excludes terminal rows. So once an order is terminal in the DB, it is **never looked at again**, regardless of what Binance says.

**Net effect:** the system can only ever move an order *toward* terminal, never resurrect one. It is structurally incapable of learning about (a) an order that is live on Binance but terminal/missing in the DB, or (b) a fill it missed if the order was already (wrongly) terminalized. Both are the reported symptom.

### RC-2 (Primary, correctness): Conditional-order identity across Binance's two order books + the fill event is held together by string conventions and unverified assumptions, not a relational model.

Conditional orders (`STOP_MARKET`, `TAKE_PROFIT_MARKET`) are placed on Binance's **algo** endpoint (`/fapi/v1/algoOrder`, `binance_rest.py:346-375`) but their **fills** arrive on the **user-data-stream** as `ORDER_TRADE_UPDATE` and are matched **purely by `clientOrderId`** (`binance_user_stream.py:126` → `order.get("c")`; matched in `on_execution_report` by `get_order_by_client_id`, `order_manager.py:415`). The entire live conditional-fill path depends on the assumption (asserted in a code comment at `binance_rest.py:366-368`, **not verified in code**) that the triggered child order's `ORDER_TRADE_UPDATE` reuses the original `clientAlgoId`. If that assumption is ever false for a given order type/endpoint/testnet build, the fill is dropped as "unknown client_order_id — ignored" (`order_manager.py:416-418`), the position is never closed, the bracket row stays `NEW`, and the sibling is never cancelled — the exact BCHUSDC naked-position incident.

Sibling/parent relationships are likewise reconstructed by convention (`NXS_EXIT_{position_id}_{leg}` prefix + shared `position_id`, `idempotency.py:46-53`, matched in `_handle_exit_fill` `order_manager.py:740-741` and `_flatten_position` `order_manager.py:874-877`) rather than explicit columns. This is why self-cancel / mis-route bugs keep reappearing in *different* call sites.

**RC-1 makes every RC-2-class mistake permanent and invisible.** Together they are the recurring failure.

---

## 3. First Point of Divergence (Binance State ≠ Application State)

The live capture (§1a) resolved which divergence actually fires in practice. It is **not** the fill-matching point (D1 disproven). The **first divergence for a conditional order**, as observed live, is at **bracket placement**:

> **At bracket-placement time, the stop-loss leg fails to rest on Binance** (verified live: `-2021`-class rejection right after entry) **and is then marked `EXPIRED` with no retry.** At that instant, the app's intent ("this position has a stop-loss at X") diverges permanently from Binance ("no such order"), and RC‑1 guarantees nothing ever notices. **(D11 + D2)**

The second, independent divergence is at **any point an order leaves the DB's non-terminal set while still (or again) live on Binance** — no reconciliation reads Binance's conditional book to correct it, producing the 8 orphaned live conditionals observed. **(RC‑1 / D2)**

The **modify-after-execution feature** adds its own code-verifiable divergence:

> **`_update_exit_bracket` writes the new TP/SL price to the DB and clears the pending flag *before* the replacement order is confirmed resting** (`order_manager.py:681-704`). If the subsequent `_place_and_track` fails, Binance = "old cancelled, no new," DB = "new price active." **(D4)**

Everything else (wrong PnL, duplicate/ghost brackets) is downstream of these, made permanent by RC‑1.

---

## 4. Order Lifecycle Trace (Creation → Binance → DB → WS → Workers → Reconciliation → UI)

**Entry (happy path, live):**
1. Candle closes → strategy emits `SignalEvent` (gated on `is_flat()` from `PositionStore`, `base_strategy.py:29-38`) → `TradingEngine.handle_message` → `OrderManager.submit_entry` (`order_manager.py:145`).
2. `submit_entry` validates price/qty, re-checks `is_flat`, runs risk checks, generates a time-bucketed `client_order_id` (`idempotency.py:16-43`), checks for a duplicate row, writes `PENDING_NEW` intent (`repository.create_pending_order`), then `_place_and_track`.
3. `_place_and_track` (`order_manager.py:206`) calls `broker.place_order`. Entry is `MARKET` → regular `/fapi/v1/order`. Ack → DB updated to `NEW` (guarded against status regression, `order_manager.py:266-268`).
4. Fill arrives async on user-data-stream → `on_execution_report` (`order_manager.py:409`) → state machine `NEW→FILLED` → `_handle_entry_fill` → `create_position` + link `position_id` on the order → `PositionStore.upsert` → `_place_exit_brackets`.
5. `_place_exit_brackets` (`order_manager.py:507`) computes SL/TP, writes both to the position, then for each leg writes a `PENDING_NEW` bracket row (`NXS_EXIT_{pos}_{SL|TP}`) and `_place_and_track(..., stop_price=trigger, reduce_only=True)` → `/fapi/v1/algoOrder`.

**Conditional rest → trigger → fill:**
6. Bracket rests on Binance (algo book). DB row `NEW`, `position_id` set, `order_type=STOP_MARKET/TAKE_PROFIT_MARKET`.
7. Reconciliation every 15s: `get_order(clientAlgoId)` tries regular book (miss, quiet) → algo book → normalizes `algoStatus` (`binance_rest.py:464-472`). While resting it maps to `NEW`, resets `dead_check_count`, stamps `last_checked_at` → backs off to 300s cadence.
8. On trigger, Binance spawns a child order and fills it → `ORDER_TRADE_UPDATE` (**RC-2 dependency**). If matched → `on_execution_report` → `NEW→FILLED` → `_handle_exit_fill` (`order_manager.py:710`) → `close_position` (realized PnL from `event.average_price`) → `PositionStore.remove` → cancel sibling bracket by `position_id` (`order_manager.py:738-744`).

**UI:** `/api/orders` (`api_server.py:1122`) shows the recent 50/200 rows by status; `/api/positions` (`api_server.py:1185`) shows `positions WHERE status='OPEN'` plus not-yet-filled entry orders. **Both read the DB only.** A conditional order wrongly terminalized in the DB simply *disappears* from these views while resting on Binance.

---

## 5. Enumerated Divergence Points & Defects

| ID | Where | Defect | Consequence |
|----|-------|--------|-------------|
| **D1** | `binance_user_stream.py:126`, `order_manager.py:415-418`, `binance_rest.py:366-368` | ~~Live conditional fill matched only by `clientOrderId`, assumed == `clientAlgoId`.~~ **VERIFIED NOT A BUG (§1a):** the triggered fill reuses `clientAlgoId`; live matching works. Residual risk: fills lost during a WS disconnect gap (recoverable only via reconciliation, subject to D2/D9). | Downgraded. Only bites on a WS outage. |
| **D2** | `order_manager.py:909-992`, `repository.py:142-190`, `state_machine.py:34-46`, `trading_engine.py:465-509` | Reconciliation is DB→broker only; terminal states never revisited; `get_open_orders()`/`get_positions()`/`openAlgoOrders` never used to repair DB. | **Every wrong terminalization is permanent & invisible. The recurrence engine.** Confirmed live: 8 orphan conditionals + 3 EXPIRED-but-needed SL legs, none ever revisited. |
| **D3** | `binance_rest.py:464-472`, `order_manager.py:1005-1020`, `_handle_exit_fill:722-727` | Reconciliation-discovered algo fill could take `avgPrice`/`executedQty` from `actualPrice`/`actualQty`=`"0"`. **Downgraded to LOW (§1a):** post-trigger `get_order` finds the real order on the regular book with correct fill data first; only reachable if that lookup also fails. | Rare wrong-PnL. |
| **D4** | `order_manager.py:681-708` (`_update_exit_bracket`) | New TP/SL price written to DB **and pending flag cleared before** `_place_and_track` confirms the replacement rests. On broker failure, old order already cancelled, nothing re-drives. | **The exact "modify after execution" feature:** naked position + DB claims new price is live. Not retried. |
| **D5** | `_update_exit_bracket`, `_flatten_position:869-900`, `_handle_exit_fill` | All replace/modify flows are **cancel-then-place**, two non-atomic broker calls. Never place-then-cancel; no atomic replace. | Any interruption between the two = naked (or double-bracketed) position. |
| **D6** | `_place_and_track:247-288` + `on_execution_report` | Two independent code paths (sync ack + async WS) mutate the same order/position; guarded case-by-case, not by an idempotent event model. | Entry-fill-processed-twice → misrouted to `_handle_exit_fill` → position closed at $0, brackets cancelled (the BCHUSDC incident, `reopen_naked_bchusdc_position.py`). |
| **D7** | `_handle_exit_fill:740-741`, `_flatten_position:874-877`, `_update_exit_bracket:643-676` | Parent/sibling/bracket relationships derived from `position_id` + `NXS_EXIT_` prefix + id-walking (`_R2/_R3…`), not explicit relations. | Self-cancel and mis-route bugs recur per call site; a ghost (wrongly-EXPIRED-but-live) bracket is invisible to sibling-cancel → later triggers as a duplicate/unwanted order. |
| **D8** | `positions` model (`position.py:8-19`), `submit_entry:159-201` | "One OPEN position per (bot_id,symbol)" and "one live bracket per (position,leg)" enforced in code only, no DB constraint. Idempotency key bucketed to 1s (`idempotency.py:33`) but `is_flat()` stays true until a fill lands. | Delayed fill + signals on consecutive candles → duplicate entry orders/positions; PositionStore silently overwrites one. |
| **D9** | `repository.py:177-179` | Missed-fill self-heal (the documented reason resting orders are reconciled, `repository.py:150-157`) only runs while the order is non-terminal in the DB. | If D2 wrongly terminalized the bracket, the missed-fill recovery **cannot fire.** RC-1 disables its own backstop. |
| **D10** | `api_server.py:1352-1431`, `trading_engine.py:337-412` | Modify/close/TP/SL are DB-flag handoffs polled every 5s; flags are mutable single columns that get cleared. | 5s latency; rapid successive edits can lose-update; a cleared flag = lost action (compounds D4). |
| **D11** | `order_manager.py:507-578` (`_place_exit_brackets`), `resolve_stale_orders:962-991` | **A failed bracket leg is never retried, and a half-protected position is never detected.** SL and TP are placed as two independent orders; if one fails (e.g. Binance `-2021 "would immediately trigger"` because the SL sits just below entry), that leg ends `EXPIRED` and the position keeps only the other leg forever. | **Confirmed live (§1a): 3 of 9 open positions running with no stop-loss for hours. The most dangerous finding — direct capital risk.** |

---

## 6. Conditional-Order Analysis — why they disappear / go inconsistent

Concrete sequences (each observed-class, tied to code):

1. **Wrong `EXPIRED` (historical, patched repeatedly, still possible via any un-patched miss path).** `resolve_stale_orders` gets `None` from `get_order` for `_DEAD_CHECK_THRESHOLD` cycles → marks the bracket `EXPIRED` (`order_manager.py:974-991`) though it rests on Binance. It vanishes from `/api/orders`/`/api/positions`, and per **D2** is never rechecked. The `429`-handling (`binance_rest.py:51-53`) and 3-miss grace (`order_manager.py:793`) reduce the *frequency* but the mechanism (terminalize-on-negative-lookup with no reverse repair) is intact.
2. **Ghost duplicate.** After a wrong `EXPIRED`, a later `_update_exit_bracket`/re-arm sees `existing.status in _DEAD_ORDER_STATUSES` → places `_R2` **without cancelling the still-live original** (it believes the original is dead). Now **two** conditional orders rest on Binance for one leg; the DB tracks one. On close, sibling-cancel (`position_id` + DB-open) misses the ghost → it lingers, can later trigger.
3. **Missed live fill (D1).** Conditional triggers, `ORDER_TRADE_UPDATE` not matched → position stays OPEN, DB shows the bracket `NEW`. Reconciliation *may* self-heal via algo `get_order`→`FILLED`, but with **D3** wrong PnL; if the bracket was already terminalized (D2), it can't self-heal at all.
4. **Naked after modify (D4/D5).** Covered in §7.

The common denominator is **RC-1**: none of these are individually detectable or reversible because the app never asks Binance "what orders do you actually have for this symbol?" and repairs itself.

---

## 7. New Feature — "Modify limit order price after execution" (→ 7.900)

Mapping to code: after a LIMIT entry fills and a position opens with a conditional (TP/SL) bracket, "changing the price" is the dashboard **Edit Take-Profit / Edit Stop-Loss / re-price Limit-Close** action → `POST /api/positions/{id}/take-profit|stop-loss|close` (`api_server.py:1385-1431`) → sets `pending_*_price` / `close_limit_price` → worker poll (`trading_engine.py:370-412`) → `OrderManager.update_take_profit`/`update_stop_loss` → `_update_exit_bracket` (`order_manager.py:610`) (or `_flatten_position` for limit-close re-price).

**Verdict against your checklist:**

| Requirement | Status | Notes |
|---|---|---|
| Conditional order **updated, not duplicated** | ⚠️ Mostly, but not guaranteed | Same-leg id-walking replaces the latest attempt. **But** if the prior attempt was wrongly `EXPIRED` (D2), it places a new one *without cancelling the live original* → **duplicate on Binance** (§6.2). |
| **No new basic order created** | ✅ | Correct — it reuses the position's leg id family; it does not open a new entry/position. |
| **No conditional cancelled without replacement** | ❌ | **D4/D5:** old cancelled first; if placement fails, no replacement rests. Naked. |
| **DB == Binance final state** | ❌ | **D4:** DB price + pending-flag updated before placement confirmed. On failure DB lies. |
| Binance final price == stored price | ❌ | Same as above. |
| **Repeated modifications → no duplicates** | ⚠️ | Usually OK via id-walking; breaks under D2 (ghost) or a crash mid-replace. |
| **Concurrent updates safe** | ❌ | **D10:** two rapid edits share one mutable column; poll can clear a not-yet-seen value → lost update. No lock. |
| **Failed API request leaves DB correct** | ❌ | **D4:** the defining failure of this feature. |
| Retries idempotent | ⚠️ | Poll clears the flag on success, so it won't re-drive — which *also* means a failed attempt is **not** retried. |
| WS events from the modify handled | ⚠️ | Cancel of old + place of new both surface on WS; `on_execution_report` no-ops on repeats, but relies on D6-style guards. |
| Reconciliation won't overwrite correct state with stale data | ⚠️ | Resting-confirm path is fine; the danger is the reverse (D2 terminalizing a good replacement). |

**Bottom line:** the feature is correct on the happy path and correctly avoids creating a *basic* order, but it is **not crash/failure-safe**: its first DB write commits the new state before the exchange confirms it, and its cancel-then-place ordering means any failure leaves the position unprotected with the DB misreporting success.

---

## 8. Race Conditions & Concurrency

- **R1 — sync ack vs async fill (D6):** `_place_and_track` applies a terminal ack while the WS delivers the same/next status. Documented and partly guarded (`order_manager.py:255-268`), but structurally racy; produced the BCHUSDC $0-close.
- **R2 — duplicate entry (D8):** `is_flat()` stays true until a fill lands; two signals across candles (or two engine instances) → two entries. Mitigated by the singleton lock (`trading_engine.py:645`) for the *two-process* case, not the *two-candles-one-process* case.
- **R3 — lost update on modify (D10):** rapid TP edits share `pending_take_profit_price`; poll-read/clear can drop one.
- **R4 — reconciliation vs live action:** `resolve_stale_orders` can fire on an order mid-replace; because it keys on the same client_order_id and no per-order lock exists, its `on_execution_report(FILLED)` can interleave with `_update_exit_bracket`'s cancel/place. No advisory lock per (bot,symbol) or per order anywhere.
- **R5 — no atomic multi-step:** every "cancel A then place B" (replace/flatten) and "close position then cancel siblings" is a sequence of independent commits + broker calls; a crash at any seam leaves a partial state that only a bidirectional reconciler (absent) could repair.

There is **no locking layer** (no DB row locks / `SELECT … FOR UPDATE`, no advisory locks, no per-symbol serialization) around order mutations beyond the coarse process-singleton.

---

## 9. Failure Scenarios (Binance / WS / DB / worker / network)

- **Binance timeout on place:** intent stays `PENDING_NEW` (good) → reconciliation resolves via `get_order` (good) **unless** the outcome is a conditional whose fill semantics hit D1/D3, or the order later gets wrongly terminalized (D2).
- **Binance timeout on cancel (during replace/flatten):** `_cancel_and_mark` leaves the row untouched and returns (`order_manager.py:398-400`) — but callers proceed to place the replacement anyway in some paths, or clear the pending flag (D4) → naked or duplicate.
- **WS disconnect:** `binance_user_stream._run` reconnects with a fresh listenKey (`binance_user_stream.py:97`) — good — but **any fills during the gap are lost** and only recoverable via reconciliation, which is subject to D2/D3/D9. Binance does not replay missed user-stream events.
- **listenKey expiry:** keepalive every 30 min (`binance_user_stream.py:19,75-82`); a failed keepalive only logs — the next reconnect gets a fresh key, but the gap's fills are lost (as above).
- **DB failure mid-sequence:** commits are per-step (`repository.create_pending_order`/`update_order`/`update_position` each commit separately). A failure between "cancel old (broker+DB)" and "place new" = naked; between "create position" and "place brackets" = unprotected position with no bracket rows.
- **Worker crash/restart:** `PositionStore.load_from_db` + `resolve_stale_orders` on boot (`trading_engine.py:657-658`) recover *DB-known* non-terminal orders only. Orders wrongly terminalized pre-crash stay dead; live-on-Binance-only orders are never learned. Pending modify flags re-drive (can re-fire D4).
- **Monitor process:** DB-only watchdog; can trip the kill switch and *alert* on staleness/mismatch but cannot repair.

---

## 10. Permanent Solution (architecture, not another patch)

Two structural changes eliminate the *class* of bug; the rest are hardening.

### S-1 — Make Binance the source of truth via a **bidirectional reconciler** (fixes RC-1, D2, D9, and makes D1/D3/D5 self-healing).

**Status: first version IMPLEMENTED 2026-09-13** — see §1b. `execution/brokers/binance_rest.py: get_open_orders()` now merges the regular + algo books; `execution/oms/order_manager.py: reconcile_broker_state()` (run every `BROKER_RECONCILE_INTERVAL_SECONDS`, default 30s, via `trading_engine.py`'s `_periodic_broker_reconciliation`) implements items 1–3 below for **orders**. Items 4–5 (full position-level adopt/reopen, and a "terminalized locally, later found live" audit trail) and the **positions** side of item 2 remain open work.

Add a periodic **full reconciliation** (e.g. every 30–60s and on every reconnect/boot), per traded symbol:
1. `openOrders = broker.get_open_orders(symbol)` and `positions = broker.get_positions()` — **including the algo/conditional book.** ✅ done for orders.
2. **Broker→DB:** for every open order on Binance with no matching non-terminal DB row → **re-import/repair** it (create or un-terminalize a row keyed by `clientOrderId`/`clientAlgoId`). This is the missing direction that would have auto-fixed every "conditional on Binance, gone from app" incident. ⚠️ Currently detect-and-alert only (`untracked_broker_orders_detected` flag) — auto-repair still needs S-2's relational model to know which bot/position/leg an untracked order belongs to.
3. **DB→broker:** for every non-terminal DB order absent from Binance's open set → confirm terminal via `get_order` (with the existing miss-grace) before terminalizing. ✅ done (`reconcile_broker_state`'s Direction 1, reusing `resolve_stale_orders`'s `_reconcile_one_order`).
4. **Positions:** reconcile size/side/entry against `get_positions`; a DB-OPEN position flat on Binance → close (already partially done reactively in `_reconcile_reduce_only_rejection`); a Binance position with no DB row → adopt or alert. Not yet done as its own periodic sweep (only reactive, on a ReduceOnly rejection).
5. Terminal states become **provisional, not absolute** — reconciliation may reopen a row it can prove is still live on Binance. (Keep an audit column for "terminalized locally, later found live.") Not yet done.

### S-2 — Replace string-convention relationships with a **first-class relational order model** (fixes RC-2, D7, most of D4/D5 correctness).
- Explicit columns/tables: `parent_order_id`, `oco_group_id`, `leg` (`SL`/`TP`/`ENTRY`/`CLOSE`), `order_book` (`REGULAR`/`ALGO`), and store **both** `client_order_id` and the Binance `algoId`/`orderId` and the **triggered child `orderId`** so a fill can be matched by *any* identifier, not just `clientOrderId`. This directly de-risks D1 (match the fill by child orderId when clientOrderId differs).
- Match `on_execution_report` on `(clientOrderId OR exchange orderId OR algoId OR child orderId)`.

### S-3 — Atomic, safe replace + idempotent modify (fixes D4/D5/D10).
- **Place-then-cancel** for TP/SL/limit-close replacement: place the new leg, confirm it rests, *then* cancel the old — so a failure never leaves the position unprotected (at worst briefly double-bracketed, which reduce-only makes harmless).
- Write DB "desired price" / clear the request flag **only after** the replacement is confirmed resting. Model the modify request as its own row with a status (`REQUESTED→PLACING→DONE/FAILED`), not a nullable price column that gets cleared, so failures are retriable and concurrent edits don't lose-update.

### S-4 — Idempotent event application (fixes D6).
- Apply execution reports through a single idempotent function keyed on `(order identity, exchange event/update id, status)`; ignore any event whose effect is already applied. Route entry-vs-exit by an explicit `leg`/`parent` field, never by "is `position_id` already set."

### S-5 — Serialize per-(bot,symbol) order mutations (fixes R1–R5).
- A per-`(bot_id, symbol)` async lock (or DB advisory lock) around submit/modify/close/reconcile so ack-handling, WS fills, reconciliation, and dashboard actions can't interleave on the same position.

### S-6 — DB invariants (fixes D8).
- Partial-unique index: one `OPEN` position per `(bot_id, symbol)`; one live bracket per `(position_id, leg)`.

**Do S-1 and S-2 first** — they convert the whole class of "silently drifted forever" into "auto-repaired within one reconciliation cycle," which is the behavior you actually want and the thing every prior fix was missing.

---

## 11. Recommended Order State Machine & Source of Truth

- **Source of truth = the exchange.** The DB is a *cache* that reconciliation keeps convergent, not an independent ledger.
- States: `PENDING_NEW → NEW → (PARTIALLY_FILLED) → FILLED` and `→ CANCELED/REJECTED/EXPIRED`, **plus** the ability for reconciliation to move a locally-terminal row back to `NEW`/`FILLED` when Binance proves it (a `LOCAL_TERMINAL_UNCONFIRMED` sub-state or a `reconciled_from` audit field). Conditional-specific: `NEW(resting) → TRIGGERED → FILLED`, with `TRIGGERED` mapped from algo `TRIGGERED`/`FINISHED` and the fill price taken from the **child order**, never from `actualPrice="0"`.
- Every transition carries `source ∈ {ACK, WS, RECONCILE}` and an exchange event id for idempotency.

---

## 12. Reconciliation Strategy (continuous Application == Binance)

- **On boot & on every WS reconnect:** full bidirectional reconcile (S-1) before processing new signals.
- **Steady state:** lightweight per-order recheck (existing `resolve_stale_orders`, kept) **plus** a full `get_open_orders`+`get_positions` sweep every 30–60s.
- **Invariant checks each sweep:** (a) every OPEN position has exactly its expected live brackets on Binance (else re-arm — the automated version of `reopen_naked_bchusdc_position.py`); (b) no orphan Binance order without a DB row; (c) no DB-open order absent from Binance without confirmed-terminal proof.
- **Alert + auto-repair**, not alert-only (upgrade `_poll_position_reconciliation`).

---

## 13. Testing Strategy (must exist before/with the fix)

Unit (no infra): state-machine transitions incl. reconcile-reopen; idempotency key generation; **fill-matching by any identifier** (D1); atomic place-then-cancel replace (D4/D5); event idempotency incl. duplicate & out-of-order (D6); PnL never computed from a zero price (D3).
Integration (mock broker + real DB): full bidirectional reconcile re-imports a Binance-only order and un-terminalizes a wrongly-EXPIRED-but-live order (D2); modify-price failure leaves DB == "old still live," retriable (D4); crash between cancel and place recovered by reconcile (D5); duplicate/late/missing WS events (scenarios 19–20); restart mid-position reloads correct state (scenario 16–17).
Your listed scenarios 1–21 map cleanly onto these; the currently-failing ones without the fix are **8–10, 13–21**.

---

## 14. Risk Assessment of the Proposed Changes

- **S-1 bidirectional reconcile — highest value, highest care.** Auto-repair that *creates/places* orders must be conservative: verify against Binance twice, place-then-cancel, and rate-limit the sweep (the very thing that caused the 429→wrong-EXPIRED loop). Risk: an over-eager reconciler double-arms brackets — mitigated by S-6 invariants and reduce-only.
- **S-2 schema change — migration risk.** Backfill existing `NXS_EXIT_` rows into the new relational columns; keep the old client-id parsing as a fallback for one release.
- **S-3 place-then-cancel — transient double-bracket.** Harmless with reduce-only; must confirm rest before cancel to avoid a moment of *no* protection.
- **S-5 locking — throughput / deadlock.** Per-(bot,symbol) locks are fine at this scale; avoid a global lock.
- **General:** all changes are in the live path — validate on Testnet (already the current target) with the existing manual repair scripts retired into automated tests.

### The single most important thing to verify empirically before building
**RC-2/D1 hinges on Binance's real event semantics for a triggered algo/conditional order** (does the child `ORDER_TRADE_UPDATE` reuse `clientAlgoId`, and does `/fapi/v1/algoOrder` behave as the code assumes on the current Demo host `demo-fapi.binance.com`?). Capture one live conditional order end-to-end (place → trigger → fill) and log the raw `ORDER_TRADE_UPDATE` and the algo `get_order` payload. That capture confirms whether D1/D3 are active bugs today or latent — and it should drive the exact matching keys chosen in S-2. This is verification I could not do from source alone.
