# Helpers for the recorded README demo (docs/demo/demo.tape). Each one is a
# plain curl call against the running `docker compose up` stack, so the video
# shows real requests and real responses.
API=${API:-http://api:8080}
RECEIVER=${RECEIVER:-http://fakereceiver:8090}
AUTH="Authorization: Bearer dev-api-key"
B=$'\e[1m'; G=$'\e[32m'; Y=$'\e[33m'; R=$'\e[31m'; N=$'\e[0m'

# notify KEY MODE: submit a webhook notification to the fake receiver in MODE.
notify() {
  local body resp code
  body=$(printf '{"channel":"webhook","recipient":"%s/hook?mode=%s","payload":{"order":"%s"}}' "$RECEIVER" "$2" "$1")
  resp=$(curl -s -i -X POST "$API/v1/notifications" -H "$AUTH" -H "Idempotency-Key: $1" -d "$body")
  code=$(printf '%s' "$resp" | head -1 | awk '{print $2}')
  printf '%sHTTP %s%s  ' "$B" "$code" "$N"
  printf '%s' "$resp" | grep -i '^Idempotent-Replayed' | tr -d '\r' | sed "s/^/$Y/;s/$/$N  /" | tr -d '\n'
  printf '%s' "$resp" | tail -1 | jq -c .
  # Keep the last real id: a 422 response has none.
  local nid
  nid=$(printf '%s' "$resp" | tail -1 | jq -r '.id // empty')
  [ -n "$nid" ] && ID=$nid
  return 0
}

# email KEY: submit an email notification (lands in Mailpit).
email() {
  curl -s -X POST "$API/v1/notifications" -H "$AUTH" -H "Idempotency-Key: $1" \
    -d '{"channel":"email","recipient":"user@example.com","payload":{"subject":"Welcome!","body":"Hi from the demo"}}' | jq -c .
}

# status ID: current status and every delivery attempt.
status() {
  curl -s "$API/v1/notifications/${1:-$ID}" -H "$AUTH" |
    jq -c '{status, attempts: [.attempts[] | "\(.attempt): \(.result) \(.http_status // "-")"]}'
}

# follow ID: print the status every 2s until delivered or dead.
follow() {
  local s
  while :; do
    s=$(curl -s "$API/v1/notifications/${1:-$ID}" -H "$AUTH" | jq -r .status)
    printf '  %s  %s\n' "$(date +%T)" "$s"
    case $s in delivered|dead) break ;; esac
    sleep 2
  done
  status "${1:-$ID}"
}

# burst N: submit N notifications in parallel; their ids go to /tmp/ids.
burst() {
  seq 1 "$1" | xargs -P 20 -I{} curl -s -X POST "$API/v1/notifications" -H "$AUTH" \
    -H "Idempotency-Key: burst-$RANDOM-{}" \
    -d "{\"channel\":\"webhook\",\"recipient\":\"$RECEIVER/hook?mode=ok\",\"payload\":{\"n\":{}}}" |
    jq -r .id > /tmp/ids
  echo "accepted: $(grep -c . /tmp/ids)"
}

# settle: poll every accepted burst notification until none is in flight.
settle() {
  local pending total=$(grep -c . /tmp/ids)
  while :; do
    pending=0; delivered=0
    # Fetch all statuses in parallel, then count them.
    xargs -P 20 -I{} curl -s "$API/v1/notifications/{}" -H "$AUTH" < /tmp/ids | jq -r .status > /tmp/st
    delivered=$(grep -c "^delivered$" /tmp/st)
    pending=$(grep -vc -e "^delivered$" -e "^dead$" /tmp/st)
    printf '  %s  delivered %s/%s, in flight %s\n' "$(date +%T)" "$delivered" "$total" "$pending"
    [ "$pending" = 0 ] && break
    sleep 2
  done
  [ "$delivered" = "$total" ] && echo "${G}${B}all $total delivered, 0 lost${N}"
}

# stats: what the fake receiver acknowledged (duplicates = same id twice).
stats() { curl -s "$RECEIVER/stats" | jq -c .; }
