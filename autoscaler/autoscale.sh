#!/bin/sh
# Scales the api service based on HAProxy load (in-flight + queued requests).
set -u

SERVICE=${SERVICE:-api}
MIN=${MIN_REPLICAS:-1}
MAX=${MAX_REPLICAS:-5}
TARGET=${TARGET_PER_REPLICA:-5}       # requests one replica should handle at once
INTERVAL=${INTERVAL:-10}              # seconds between checks
COOLDOWN=${SCALE_DOWN_COOLDOWN:-60}   # load must stay low this long before scaling down
STATS_URL=${STATS_URL:-"http://haproxy:8404/stats;csv"}

last_busy=$(date +%s)

scale() {
  echo "$(date '+%T') scaling $SERVICE: $1 -> $2 (load=$3)"
  docker compose up -d --no-deps --no-recreate --scale "$SERVICE=$2" "$SERVICE"
}

while true; do
  # CSV columns: 1=proxy 2=server 3=qcur (queued) 5=scur (in flight)
  load=$(wget -qO- "$STATS_URL" 2>/dev/null |
    awk -F, -v b="$SERVICE" '$1==b && $2=="BACKEND" {print $3+$5}')

  if [ -z "$load" ]; then
    echo "$(date '+%T') HAProxy stats unavailable, retrying"
    sleep "$INTERVAL"; continue
  fi

  current=$(docker compose ps -q "$SERVICE" | wc -l)
  desired=$(( (load + TARGET - 1) / TARGET ))
  [ "$desired" -lt "$MIN" ] && desired=$MIN
  [ "$desired" -gt "$MAX" ] && desired=$MAX
  now=$(date +%s)

  if [ "$desired" -ge "$current" ]; then
    last_busy=$now
    [ "$desired" -gt "$current" ] && scale "$current" "$desired" "$load"
  elif [ $((now - last_busy)) -ge "$COOLDOWN" ]; then
    scale "$current" "$desired" "$load"
    last_busy=$now
  fi

  sleep "$INTERVAL"
done
