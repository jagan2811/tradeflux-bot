#!/usr/bin/env bash
# Daily database backup on the server, keeping the last 14. Install with
#   crontab -e   ->   15 0 * * * /opt/nexus/app/scripts/deploy/backup_db.sh
# (as the `bot` user). Restore one with DEPLOY_CLOUD.md's restore steps.
set -euo pipefail
cd /opt/nexus/app
set -a; . ./.env; set +a
mkdir -p /opt/nexus/backups
out="/opt/nexus/backups/trading_db_$(date -u +%Y-%m-%d).dump"
docker exec trading_db pg_dump -U "${DB_USER:-postgres}" -Fc "${DB_NAME:-trading_db}" > "$out"
ls -1t /opt/nexus/backups/trading_db_*.dump | tail -n +15 | xargs -r rm --
echo "backup written: $out ($(du -h "$out" | cut -f1))"
