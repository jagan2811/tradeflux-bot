# Your own domain: dashboard at `https://bot.<yourdomain>` on a Vultr server

Replaces the Tailscale-only dashboard (slow, and only reachable with the VPN on) with a normal HTTPS
address that opens on any device.

```
browser ──HTTPS──► Cloudflare ──(tunnel the server opened itself)──► Vultr server
                   [optional: email code check]                       └ cloudflared → api:8000 (dashboard)
                                                                        worker, monitor, database ...
```

- **Nothing on the server is open to the internet**: `cloudflared` dials *out* to Cloudflare, the API
  stays bound to 127.0.0.1, the firewall allows SSH only (and you can SSH over Tailscale instead).
- **HTTPS certificates are automatic.** The dashboard login (username + password, 7-day sessions,
  5 wrong passwords = 15 min lockout per visitor) protects it, and Cloudflare Access can add an
  emailed one-time code in front of it (step 9).
- **Cost:** domain ~$10/year (Cloudflare sells at cost), tunnel and Access free, Vultr Tokyo
  1 vCPU / 2 GB ~$10/month.

> **One bot at a time.** The server's bot *replaces* the one on your PC — two would both trade the
> same Binance account. Step 7 stops the PC bot before the server's starts.

Below, `<SERVER_IP>` is the server's public IP and `bot.example.com` stands for your chosen address.

---

## 1. Buy the domain (Cloudflare)

1. Sign up / log in at <https://dash.cloudflare.com>.
2. **Domain Registration → Register Domains**, search a name, buy it (enable auto-renew).
   It's added to your Cloudflare account automatically — no nameserver changes needed.

## 2. Create the tunnel (Cloudflare Zero Trust)

1. In the Cloudflare dashboard open **Zero Trust**. The first time it asks for a team name and a
   plan: pick **Free** (it may ask for a card; the free plan isn't charged).
2. **Networks → Tunnels → Create a tunnel → Cloudflared**. Name it `nexus-bot`.
3. On the install screen choose **Docker**. Under **Run tunnel with Docker** use the **copy button**
   at the right of the grey box (the command is cut off on screen), paste it into a private note and
   keep only the long token after `--token ` (it starts with `eyJ`). Don't run that command — our
   docker-compose runs the tunnel. The token is a secret: anyone with it can attach a server to your
   domain. Don't paste it in chats.
4. **Continue** stays greyed out until a server connects — press **Cancel**. The tunnel is kept:
   **Networks → Tunnels** lists `nexus-bot` as *Inactive*. Its address is added in step 7e.
   (Lost the token? Tunnels → `nexus-bot` → Edit/Configure → Docker shows the same command again.)

## 3. Create the Vultr server

- **Location: Tokyo** (fastest to Binance; never a US region — Binance blocks US addresses).
- **Image:** Ubuntu 24.04 LTS · **Plan:** 1 vCPU / 2 GB (Regular, ~$10/month).
- **SSH key:** add your PC's public key (`$HOME\.ssh\nexus_vultr.pub`); no password login.
- Note the **public IP** → `<SERVER_IP>`.

> If Vultr gives you an IP you used before, SSH warns "REMOTE HOST IDENTIFICATION HAS CHANGED".
> Remove the old entry once, then connect again: `ssh-keygen -R <SERVER_IP>`

## 4. Set the server up (once)

On your PC (PowerShell):

```powershell
scp -i $HOME\.ssh\nexus_vultr D:\trading_bot_v3\scripts\deploy\setup_server.sh root@<SERVER_IP>:/root/
ssh -i $HOME\.ssh\nexus_vultr root@<SERVER_IP> "bash /root/setup_server.sh"
```

It updates Ubuntu, installs Docker, turns the firewall on (SSH only), creates the `bot` user and
`/opt/nexus`, and installs Tailscale — open the login link it prints so you can also reach the server
as `ssh bot@nexus-bot` (handy, and lets you close public SSH later).

## 5. Copy the bot and its settings

Commit your work first (the copy is made from the last commit). Then on the PC:

```powershell
cd D:\trading_bot_v3
git archive --format=tar.gz -o nexus.tar.gz HEAD
scp -i $HOME\.ssh\nexus_vultr nexus.tar.gz bot@<SERVER_IP>:/opt/nexus/
scp -i $HOME\.ssh\nexus_vultr .env bot@<SERVER_IP>:/opt/nexus/env.upload
```

On the server (`ssh -i $HOME\.ssh\nexus_vultr bot@<SERVER_IP>`):

```bash
mkdir -p /opt/nexus/app && cd /opt/nexus/app
tar -xzf ../nexus.tar.gz
mv ../env.upload .env && chmod 600 .env
nano .env
```

Add these two lines at the end of `.env` (paste your token from step 2), save with Ctrl+O, Enter, Ctrl+X:

```
COMPOSE_PROFILES=tunnel
CLOUDFLARE_TUNNEL_TOKEN=<the token from step 2>
```

Then build (a few minutes on 1 vCPU):

```bash
docker compose build
```

Your dashboard login (username + password hash) is already in the copied `.env`, so it carries over.
To change it later: `python3 scripts/set_dashboard_password.py` then `docker compose up -d`.
Forgot it: use **Forgot password?** on the login page -- a one-time code goes to your alert channel
(`ALERT_WEBHOOK_URL`), so keep that channel private.

## 6. Binance

The **demo** account has no IP restriction — nothing to do. (Before real money: a **new mainnet
key** restricted to `<SERVER_IP>` only, Futures on, withdrawals off — see the go-live checklist.)

## 7. Move over from the PC (about 10 minutes)

Open positions keep their take-profits on Binance throughout; the server's bot picks them up.

**a. Block new entries** — on the PC dashboard (<http://localhost:8000>) press **Emergency Stop**.

**b. Stop the PC bot** — in the Terminal panel press **Ctrl+C** in the **Trading Engine** tab and the
**Monitor Loop** tab, and stop the local API (or ask Claude to). Check nothing is left (PowerShell):

```powershell
Get-CimInstance Win32_Process -Filter "Name like 'python%'" | Select-Object ProcessId, CommandLine
```

It should list none of `trading_engine`, `monitor_loop`, `api_server`. Keep the scheduled task
**"Nexus Trading Bot"** disabled.

**c. Copy the database** (PowerShell's `>` would corrupt it, so it's written inside the container):

```powershell
docker exec trading_db pg_dump -U postgres -Fc trading_db -f /tmp/trading_db.dump
docker cp trading_db:/tmp/trading_db.dump D:\trading_bot_v3\trading_db.dump
scp -i $HOME\.ssh\nexus_vultr D:\trading_bot_v3\trading_db.dump bot@<SERVER_IP>:/opt/nexus/
```

**d. Restore it and start everything** — on the server, in `/opt/nexus/app`:

```bash
docker compose up -d --wait timescaledb
docker cp ../trading_db.dump trading_db:/tmp/trading_db.dump
docker exec trading_db sh -c "pg_restore -l /tmp/trading_db.dump | grep -v _timescaledb > /tmp/restore.list && pg_restore -U postgres -d trading_db --no-owner -L /tmp/restore.list /tmp/trading_db.dump && echo RESTORE OK"
docker compose up -d
docker compose ps
```

`docker compose ps` should show `api`, `worker`, `monitor`, `backtest_worker` and `cloudflared`
**running** and `migrate` **exited (0)**. Check the tunnel connected:

```bash
docker compose logs --tail 20 cloudflared
```

Look for `Registered tunnel connection` (four of them). In Zero Trust → Tunnels it now shows **Healthy**.

**e. Give it its address** — Zero Trust → **Networks → Tunnels → `nexus-bot`** → **Published
application routes** (older screens: **Public hostname**) → **Add**:

- Subdomain: `bot` · Domain: your domain · Path: empty
- Service: Type **HTTP**, URL **`api:8000`**
- Save. Cloudflare creates the DNS record by itself; the address works within a minute.

## 8. Open the dashboard

Open **`https://bot.example.com`** on your PC or phone (no VPN needed).

1. Sign in with your dashboard username and password.
2. Check the header shows no problems and **Positions** lists your open trades.
3. Press **Resume** to lift the emergency stop, then in **Bot Center** start the bots you want
   (**Run all** starts every bot).

## 9. Optional: emailed code before the login page (Cloudflare Access)

Strangers and scanners then never even reach your sign-in page.

1. Zero Trust → **Access → Applications → Add an application → Self-hosted**.
2. Name `Nexus dashboard`, domain **`bot.example.com`**, session duration e.g. **1 week**.
3. Policy: name `Me`, Action **Allow**, Include → **Emails** → your email address.
4. Login method: **One-time PIN**. Save.

Opening the site now asks for your email first and sends a code; then your normal dashboard login.

## 10. Finish

- **Daily backups** on the server (as `bot`): `crontab -e`, add
  `15 0 * * * /opt/nexus/app/scripts/deploy/backup_db.sh`
- **Optional, close public SSH** once `ssh bot@nexus-bot` (Tailscale) works:
  `ssh root@nexus-bot "ufw allow in on tailscale0 to any port 22 && ufw delete allow OpenSSH"`
  (from then on SSH only over Tailscale — keep Tailscale running on your PC).
- The PC's database container can stay (it's no longer used) or be stopped.

---

## Day to day

| Task | On the server (`ssh bot@nexus-bot`, in `/opt/nexus/app`) |
|---|---|
| What's running | `docker compose ps` |
| Engine log | `docker compose logs -f --tail 100 worker` |
| Tunnel log | `docker compose logs --tail 50 cloudflared` |
| Restart everything | `docker compose restart worker monitor api backtest_worker cloudflared` |
| Update to new code | PC: commit, `git archive` + `scp` as in step 5 → server: `tar -xzf ../nexus.tar.gz` then `docker compose up -d --build` |
| Back up now | `scripts/deploy/backup_db.sh` |

**Site doesn't open?** `docker compose ps` (is `cloudflared` running?) and its log; in Zero Trust →
Tunnels the tunnel must be **Healthy** and the public hostname's service must be `http://api:8000`.
**If the server is down,** your positions still have their take-profits on Binance.
