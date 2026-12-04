#!/usr/bin/env sh
# Records the worker's dispatch consumer lag (sum over partitions) every 5 s
# until it reaches 0, as "<seconds since start> <lag>" lines. Run it right
# after k6 finishes:  sh loadtest/lag.sh > loadtest/results/r200.lag.txt
# notif_consumer_lag is refreshed by the worker every 15 s, so a reading can
# be up to 15 s old. A 0 in the first 20 s may predate the load, so the
# series ends at the first 0 after that.
start=$(date +%s)
while :; do
  elapsed=$(( $(date +%s) - start ))
  lag=$(curl -s localhost:9102/metrics |
    awk '/^notif_consumer_lag\{group="notification-worker-dispatch"/ {s += $2} END {print s + 0}')
  echo "$elapsed $lag"
  [ "$lag" = "0" ] && [ "$elapsed" -ge 20 ] && break
  sleep 5
done
