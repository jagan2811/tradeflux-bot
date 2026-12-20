#!/usr/bin/env bash
# One-time setup of a fresh Ubuntu 24.04 server for the trading bot.
# Run as root:   bash setup_server.sh [tailscale-name | --no-tailscale]
# --no-tailscale skips Tailscale: SSH by IP, dashboard through the Cloudflare
# tunnel (DEPLOY_DOMAIN.md).
# The Tailscale name defaults to nexus-bot; pass another (e.g. nexus-tokyo)
# when an older server still holds that name.
# See DEPLOY_CLOUD.md for the whole procedure.
#
# What it does:
#   - system updates, automatic security updates, UTC clock, 2 GB swap
#   - a `bot` user that owns /opt/nexus (the bot's folder)
#   - Docker + Compose
#   - firewall: only SSH in; everything else closed (the dashboard is
#     reached over Tailscale, and Docker publishes the API on 127.0.0.1 only)
#   - Tailscale, logged in with SSH enabled
set -euo pipefail
TS_NAME="${1:-nexus-bot}"

if [[ $EUID -ne 0 ]]; then
  echo "Run this as root (sudo bash setup_server.sh)." >&2
  exit 1
fi

echo "== System updates"
export DEBIAN_FRONTEND=noninteractive
apt-get update -y
apt-get upgrade -y
apt-get install -y ca-certificates curl ufw unattended-upgrades
dpkg-reconfigure -f noninteractive unattended-upgrades
timedatectl set-timezone UTC

echo "== Swap (2 GB) -- headroom for backtests"
if ! swapon --show | grep -q /swapfile; then
  fallocate -l 2G /swapfile
  chmod 600 /swapfile
  mkswap /swapfile
  swapon /swapfile
  echo "/swapfile none swap sw 0 0" >> /etc/fstab
fi

echo "== Docker"
if ! command -v docker >/dev/null; then
  curl -fsSL https://get.docker.com | sh
fi
systemctl enable --now docker

echo "== User 'bot' and /opt/nexus"
id bot >/dev/null 2>&1 || adduser --disabled-password --gecos "" bot
usermod -aG docker bot
mkdir -p /opt/nexus
chown bot:bot /opt/nexus
if [[ -f /root/.ssh/authorized_keys ]]; then
  mkdir -p /home/bot/.ssh
  cp /root/.ssh/authorized_keys /home/bot/.ssh/authorized_keys
  chown -R bot:bot /home/bot/.ssh
  chmod 700 /home/bot/.ssh && chmod 600 /home/bot/.ssh/authorized_keys
fi

echo "== Firewall: SSH only"
ufw default deny incoming
ufw default allow outgoing
ufw allow OpenSSH
ufw --force enable

if [[ "$TS_NAME" == "--no-tailscale" ]]; then
  echo
  echo "Done (without Tailscale). Next: copy the bot to /opt/nexus (DEPLOY_DOMAIN.md, step 5)."
  exit 0
fi

echo "== Tailscale"
if ! command -v tailscale >/dev/null; then
  curl -fsSL https://tailscale.com/install.sh | sh
fi
echo
echo "Now log this server into your Tailscale account -- open the link it prints:"
tailscale up --ssh --hostname "$TS_NAME"

echo
echo "Done. Tailscale name: $TS_NAME. Next: copy the bot to /opt/nexus (DEPLOY_CLOUD.md, step 4)."
