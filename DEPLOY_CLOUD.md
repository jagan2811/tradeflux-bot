# Running the bot in the cloud

Server: a **Singapore** VPS (Vultr or DigitalOcean), Ubuntu 24.04, **2 vCPU / 4 GB RAM** (about $20-24/month).
Dashboard access: **Tailscale** only — your own devices, nothing open to the internet.

```
your PC / phone ──(Tailscale, encrypted)──► nexus-bot server
                                             └ docker compose: database, api (dashboard), worker (engine),
                                               monitor, backtest_worker
```

> **One bot at a time.** The cloud bot *replaces* the one on your PC. Two engines with separate
> databases would both trade the same Binance account. Step 6 stops the PC bot before the server's starts.

---

## 1. Accounts you need

- **Tailscale** (free): <https://tailscale.com> — sign up, then install it on your **PC** and **phone** and log in.
- **Vultr** or **DigitalOcean**, with a payment method.
- Your **Binance demo** API key settings (to add the server's IP).

## 2. Create the server

- Region: **Singapore**. (Binance blocks US addresses — don't pick a US region.)
- Image: **Ubuntu 24.04 LTS**.
- Size: **2 vCPU / 4 GB RAM** (Vultr "Regular 4 GB" or DigitalOcean "Basic 4 GB").
- Authentication: **SSH key** (add your PC's public key), not a password.
- Note the server's **public IP** — written `<SERVER_IP>` below.

## 3. Set the server up (once)

From your PC (PowerShell):

```powershell
scp D:\trading_bot_v3\scripts\deploy\setup_server.sh root@<SERVER_IP>:/root/
ssh root@<SERVER_IP> "bash /root/setup_server.sh"
```

It updates the system, installs Docker, closes every port except SSH, creates a `bot` user and
`/opt/nexus`, and installs Tailscale. **Open the login link it prints** to add the server to your
Tailscale account. The server then shows up as **`nexus-bot`** in the Tailscale app.

From here on you can also connect over Tailscale: `ssh bot@nexus-bot`.

## 4. Copy the bot and its settings

On your PC, package the **committed** code (commit first) and copy it with your `.env`:

```powershell
cd D:\trading_bot_v3
git archive --format=tar.gz -o nexus.tar.gz HEAD
scp nexus.tar.gz bot@<SERVER_IP>:/opt/nexus/
scp .env bot@<SERVER_IP>:/opt/nexus/env.upload
```

On the server (`ssh bot@<SERVER_IP>`):

```bash
mkdir -p /opt/nexus/app && cd /opt/nexus/app
tar -xzf ../nexus.tar.gz
mv ../env.upload .env && chmod 600 .env
docker compose build
```

`.env` needs no changes: Docker points the containers at its own database by itself.

## 5. Binance: allow the server's IP

In the Binance **demo** account → API Management → your key → **Restrict access to trusted IPs**:
**add `<SERVER_IP>`** and keep your home IP for now. Withdrawals stay disabled.

> The **demo** site (demo.binance.com) has no IP restriction for its keys, so skip this step there.
> Before trading real money, create a **new mainnet key** restricted to `<SERVER_IP>` only, Futures
> enabled, withdrawals off.

## 6. Move over (about 10 minutes)

Open positions keep their take-profits on Binance throughout, and the server's bot picks them up.

**a. Block new entries** — on the PC dashboard, press **Emergency Stop** (only new entries; nothing closes).

**b. Stop the PC bot** — in an **administrator** PowerShell:

```powershell
schtasks /End /TN "Nexus Trading Bot"
schtasks /Change /TN "Nexus Trading Bot" /DISABLE
Get-Process python -ErrorAction SilentlyContinue | Select-Object Id, ProcessName   # should list none of the bot's
```

**c. Copy the database** (PowerShell's `>` would corrupt a binary file, so the dump is written inside the container and copied out):

```powershell
docker exec trading_db pg_dump -U postgres -Fc trading_db -f /tmp/trading_db.dump
docker cp trading_db:/tmp/trading_db.dump D:\trading_bot_v3\trading_db.dump
scp D:\trading_bot_v3\trading_db.dump bot@<SERVER_IP>:/opt/nexus/
```

**d. Restore it and start the bot** — on the server:

```bash
cd /opt/nexus/app
docker compose up -d --wait timescaledb
docker cp ../trading_db.dump trading_db:/tmp/trading_db.dump
docker exec trading_db sh -c "pg_restore -l /tmp/trading_db.dump | grep -v _timescaledb > /tmp/restore.list && pg_restore -U postgres -d trading_db --no-owner -L /tmp/restore.list /tmp/trading_db.dump && echo RESTORE OK"
docker exec trading_db psql -U postgres -d trading_db -c "SELECT count(*) AS bots FROM bots;"
docker compose up -d
docker compose ps
```

The restore skips TimescaleDB's own catalog rows (`_timescaledb_*`): the bot has no hypertables, and
those rows clash when the server's TimescaleDB is a newer version than the PC's. The bots count should
match your PC's. `docker compose ps` should show `api`, `worker`, `monitor` and `backtest_worker`
**running**, and `migrate` **exited (0)**.

**e. Publish the dashboard on your Tailscale network only:**

```bash
sudo tailscale serve --bg 8000
```

It prints an address like **`https://nexus-bot.<your-tailnet>.ts.net`** — that's your dashboard.

## 7. Open the dashboard

**First set the dashboard login** (once; the dashboard stays locked until you do). On the server
(`ssh bot@<SERVER_IP>`), in `/opt/nexus/app`:

```bash
python3 scripts/set_dashboard_password.py
docker compose up -d
```

It asks for a username and a password (10+ characters) and writes only a hash of the password into
`.env`. Run it again any time to change them.

On your PC or phone (Tailscale on and logged in), open **`https://nexus-bot.<your-tailnet>.ts.net`**.

1. Sign in with that username and password -- you stay signed in on that device for 7 days.
   (**Log out** is the arrow button at the top right.)
2. Check **System Health** is green and **Positions** shows your open trades.
3. Press **Resume** to lift the emergency stop.
4. In **Bot Center**, press **Run all**. The emergency stop in step 6a marked every bot Stopped, and
   Resume deliberately leaves them that way -- until you start them, no bot evaluates anything and
   Live Signals stays empty.

## 8. Finish

- Binance: **remove your home IP** from the key's trusted IPs, leaving only `<SERVER_IP>`.
- Leave the PC bot's scheduled task **disabled**. (The PC's database container can stay or be stopped.)
- Daily backups on the server (as `bot`): `crontab -e`, then add
  `15 0 * * * /opt/nexus/app/scripts/deploy/backup_db.sh`

---

## Day to day

| Task | On the server (`ssh bot@nexus-bot`, in `/opt/nexus/app`) |
|---|---|
| See what's running | `docker compose ps` |
| Follow the engine's log | `docker compose logs -f --tail 100 worker` |
| Restart everything | `docker compose restart worker monitor api backtest_worker` |
| Stop the bot | `docker compose stop worker` (positions keep their take-profits) |
| Update to new code | PC: commit, `git archive` + `scp` as in step 4 → server: `tar -xzf ../nexus.tar.gz` then `docker compose up -d --build` |
| Back up now | `scripts/deploy/backup_db.sh` |

The dashboard's **Restart all** button doesn't work under Docker (it says so) — use the restart command above.

**If the server is down:** your Binance positions still have their take-profits. Alerts (Telegram/webhook)
and the healthchecks.io pings in `.env` keep working from the server as they did from the PC.
