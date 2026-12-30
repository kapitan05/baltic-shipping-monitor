#!/usr/bin/env bash
# Disk-space guard for the 25 GB course VM.
# Warns at >=80% usage and stops the root NiFi process group at >=90% to avoid disk exhaustion.
# Cron example (every 15 min): */15 * * * * /home/vagrant/baltic-shipping-monitor/infra/check_disk.sh >> /home/vagrant/disk_guard.log 2>&1
set -euo pipefail

WARN_PCT="${DISK_WARN_PCT:-80}"
STOP_PCT="${DISK_STOP_PCT:-90}"
NIFI_API="${NIFI_API_URL:-http://localhost:9443/nifi-api}"

PCT=$(df -P / | awk 'NR==2 {gsub("%", "", $5); print $5}')
TS=$(date -u +"%Y-%m-%dT%H:%M:%SZ")

if (( PCT >= STOP_PCT )); then
  echo "[$TS] CRITICAL: root filesystem at ${PCT}% (>= ${STOP_PCT}%). Stopping NiFi ingestion."
  ROOT_ID=$(curl -sf "$NIFI_API/process-groups/root" | python3 -c "import json,sys; print(json.load(sys.stdin)['id'])" 2>/dev/null || true)
  if [[ -n "$ROOT_ID" ]]; then
    curl -sf -X PUT "$NIFI_API/flow/process-groups/$ROOT_ID" \
      -H "Content-Type: application/json" \
      -d "{\"id\":\"$ROOT_ID\",\"state\":\"STOPPED\"}" >/dev/null || true
    echo "[$TS] Stopped NiFi root group ($ROOT_ID)."
  fi
  exit 2
elif (( PCT >= WARN_PCT )); then
  echo "[$TS] WARNING: root filesystem at ${PCT}% (>= ${WARN_PCT}%). Consider pruning old bronze/logs."
  exit 1
else
  echo "[$TS] OK: root filesystem at ${PCT}%."
fi
