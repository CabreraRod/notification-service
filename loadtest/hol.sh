#!/usr/bin/env bash
# One head-of-line benchmark run on a fresh stack.
#
#   loadtest/hol.sh <label> <hang_rate> [checkout_dir]
#
# Starts checkout_dir's compose stack from scratch (down -v, up --build) under
# the fixed project name "holbench", so every run, of any commit, starts from
# the same empty state. It warms up the consumers with one notification, runs
# loadtest/hol.js (HEALTHY_RATE healthy/s plus <hang_rate> hanging/s for
# DURATION), waits until every healthy notification is delivered, and writes
# loadtest/results/hol/<label>-h<hang_rate>.{k6,sql,host}.txt next to this script.
#
# To compare commits, check the old one out in a worktree and pass its path:
#   git worktree add ../ns-before 0d5b4ed
#   loadtest/hol.sh before 5 ../ns-before
#   loadtest/hol.sh after 5
set -euo pipefail

label=${1:?label}
hang_rate=${2:?hang rate per second}
checkout=$(cd "${3:-.}" && pwd)
here=$(cd "$(dirname "$0")" && pwd)
host_here=$(cd "$here" && (pwd -W 2>/dev/null || pwd)) # docker -v needs a host path on Windows
out="$here/results/hol"
mkdir -p "$out"
name="$label-h$hang_rate"
run_id="$name-$(date +%s)"
healthy_rate=${HEALTHY_RATE:-100}
duration=${DURATION:-60s}
compose() { docker compose -p holbench --project-directory "$checkout" -f "$checkout/docker-compose.yml" "$@"; }
psql_q() { compose exec -T postgres psql -U notif -tAc "$1"; }

echo "== $name: fresh stack from $checkout ($(git -C "$checkout" rev-parse --short HEAD))"
compose down -v --remove-orphans >/dev/null 2>&1 || true
compose up -d --build --wait >/dev/null

# Warm-up: one notification, delivered once the consumer groups have joined.
curl -sf -o /dev/null -X POST localhost:8080/v1/notifications \
  -H "Authorization: Bearer dev-api-key" -H "Idempotency-Key: warmup-$run_id" \
  -H "Content-Type: application/json" \
  -d '{"channel":"webhook","recipient":"http://fakereceiver:8090/hook?mode=ok","payload":{"warmup":true}}'
for _ in $(seq 120); do
  [ "$(psql_q "select count(*) from notifications where status='delivered'")" = 1 ] && break
  sleep 1
done

# Host CPU load (Windows only), sampled every 5 s while k6 runs.
sampler=""
if command -v powershell.exe >/dev/null; then
  (while :; do powershell.exe -NoProfile -Command "(Get-CimInstance Win32_Processor | Measure-Object LoadPercentage -Average).Average" 2>/dev/null | tr -d '\r'; sleep 5; done) > "$out/$name.host.txt" &
  sampler=$!
fi

echo "== $name: k6 ${healthy_rate}/s healthy + ${hang_rate}/s hanging for $duration"
MSYS_NO_PATHCONV=1 docker run --rm --network holbench_default -v "$host_here:/loadtest:ro" grafana/k6:2.4.0 run \
  -e RUN_ID="$run_id" -e HEALTHY_RATE="$healthy_rate" -e HANG_RATE="$hang_rate" -e DURATION="$duration" \
  /loadtest/hol.js > "$out/$name.k6.txt" 2>&1
load_end=$(date +%s)
[ -n "$sampler" ] && kill "$sampler" 2>/dev/null || true

# Wait for the healthy traffic only: hanging notifications go through the
# retry tiers (~11 min) and are not what is being measured.
waited=0
while [ "$(psql_q "select count(*) from notifications where payload->>'run_id'='$run_id' and payload->>'kind'='healthy' and status<>'delivered'")" != 0 ]; do
  waited=$(( $(date +%s) - load_end ))
  if [ "$waited" -ge "${MAX_WAIT:-1800}" ]; then echo "gave up after ${waited}s"; break; fi
  sleep 5
done
waited=$(( $(date +%s) - load_end ))

{
  echo "run_id=$run_id commit=$(git -C "$checkout" rev-parse --short HEAD) healthy_rate=$healthy_rate hang_rate=$hang_rate duration=$duration"
  echo "healthy traffic fully delivered ${waited}s after the load stopped"
  compose exec -T postgres psql -U notif -v run="$run_id" < "$here/hol_report.sql"
} > "$out/$name.sql.txt"
cat "$out/$name.sql.txt"
compose down -v >/dev/null 2>&1
