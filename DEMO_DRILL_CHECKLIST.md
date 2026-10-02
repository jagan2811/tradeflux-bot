# Demo Drill — Phase 1 safety fixes

Run on the **Binance demo account** with the bot running from `D:\trading_bot_v3`. Each check triggers one safety control on purpose. Note the time, what you saw, and **Pass/Fail**. Any fail is a bug to fix before real money.

**Where to look:**
- **Dashboard:** banners, the header's problems list, and the position cards.
- **Binance demo:** Positions, Open Orders (Conditional tab too), Order History.
- **Alerts:** your Discord/Slack channel.
- **Logs:** `D:\trading_bot_v3\logs\trading_engine.log` and `monitor_loop.log`. To search the last 300 lines, run in PowerShell:
  ```
  Select-String -Path D:\trading_bot_v3\logs\trading_engine.log -Pattern "RESYNC" | Select-Object -Last 5
  ```

Order: checks 1–5 change nothing permanent. Check 6 closes **every** position, so leave it for last.

---

### 1. Stop new entries, then resume
1. Press **Emergency Stop** (stop new entries).
2. Wait 10 s, then press **Resume**.

**Expected:**
- The banner shows the stop within seconds.
- Resting limit entries are cancelled, and Binance shows no unfilled entry orders.
- Open positions keep their take-profits.
- No new entries while stopped: the stop also marks every bot Stopped in Bot Center.
- Resume succeeds once its checks pass. Bots stay Stopped until you start them again from Bot Center.

Result: ______

### 2. Take-profit edit, valid price
On one position, **Edit Take Profit** to a price on the profit side (above the current price for a long).

**Expected:**
- Within about 5 s the card shows the new price.
- Binance shows exactly **one** take-profit for that coin, at the new price.
- Log: `[TP UPDATED]`.

Result: ______

### 3. Take-profit edit, wrong side
Edit a long's take-profit to a price **below** the current price.

**Expected:**
- Refused at once, with the message "For a long, the take-profit must be above the current price…".
- Nothing changes on Binance, and the position stays open.

Result: ______

### 4. Limit close, then re-price
1. **Limit Close Position** at a price well away from the market (above the current price for a long).
2. Then request it again at a different price.

**Expected:**
- Binance shows one close order, at the newest price; the old one is cancelled.
- The take-profit is still there. Nothing closes until the price is reached.

Result: ______

### 5. Network drop (fill stream)
With positions open, turn your internet **off for about 60 s**, then on again.

**Expected:**
- Logs show a reconnect, then `[RESYNC] the fill stream reconnected -- reconciling orders with Binance now`.
- If a take-profit filled during the drop, the position closes in the dashboard within a minute.
- No "Position Ledger Mismatch" alert afterwards.
- An outage over about 15 s may send a "User-Data-Stream Reconnect Loop" alert. That's expected.

Result: ______

### 6. Close-all, with the engine killed mid-way
1. Press **Close all positions** (type CLOSE).
2. Within about 5 s, open Task Manager → Details, and end the `python.exe` whose command line contains `apps.worker.trading_engine`. (Add the "Command line" column if needed.)

**Expected:**
- The supervisor restarts the engine within about 1 minute.
- The engine resumes the unfinished close-all (log: `[EMERGENCY] Request #… close_all`).
- Every position closes; Binance shows no positions and no leftover orders.
- You get an "Emergency close-all complete" alert.
- If it stays stuck over 5 min, an "Emergency request stuck" alert arrives.
- Entries stay blocked afterwards, until you Resume.

Result: ______

### 7. (When it happens) A take-profit fills partly during an edit
If you notice a take-profit that has partly filled, edit its price.

**Expected:**
- The position shrinks by the filled part, with profit booked.
- Log: `[EXIT PARTIAL THEN CANCELED]` or `[PARTIAL EXIT FILL]`.
- No ledger-mismatch alert.

Result: ______

### 8. (When it happens) A limit entry fills partly
**Expected:**
- Within seconds, a position for the filled part opens, with its take-profit/stop-loss.
- The unfilled rest is cancelled.
- Log: `[LIMIT ENTRY PARTIAL]`.
- No "Entry Order Partially Filled Then Died" alert.

Result: ______

---

**All passed?** Then Phase 1 is complete. Next:
1. Restrict the Binance API key to your IP, if it's fixed.
2. Start Phase 2: at least 2 weeks of demo trading with no unexplained mismatches.
