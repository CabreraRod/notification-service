# Chaos test

Checks the main guarantee: **no accepted notification is lost** while the
processes and dependencies around it crash.

Scope: the worker and relay are killed with SIGKILL (and the worker stopped with
SIGTERM); Postgres and Redpanda are **restarted cleanly**, not killed. A broker
crash with acked-but-unflushed records (Redpanda write caching, RF=1 locally) is
not exercised. See the durability assumptions in the top-level README.

```sh
docker compose up -d --build
go run ./chaos -duration 3m -rate 50 -hardware "<CPU model, RAM>"
```

While it sends `-rate` notifications per second for `-duration`, it injects
these faults (spread across the run):

1. `docker compose kill worker` (SIGKILL), then start it
2. `docker compose kill relay`, then start it
3. `docker compose restart postgres`
4. `docker compose stop worker` (SIGTERM, like a deploy), then start it
5. `docker compose restart redpanda`
6. `docker compose kill worker` again

Traffic mix (fakereceiver modes): 90% `ok`, 8% `fail_first&n=1` (needs one
retry through the 10s tier), 2% `400` (must end `dead`).

When the load stops it polls every accepted notification until it is
`delivered` or `dead`, for up to `-settle` (default 5m). It writes
`chaos/last-run.json` and exits `1` if any accepted notification is **lost**
(still not terminal).

Fields in the report:

| Field | Meaning |
|---|---|
| `accepted` | requests that got `202` |
| `requests_scheduled`, `requests_sent` | rate × duration, and how many the load loop actually sent (it skips ticks while 64 requests are in flight) |
| `rejected` | requests that did not get `202`: count, grouped by cause, and the time window (offsets from the start) they happened in; not counted as accepted |
| `delivered`, `dead`, `lost` | final status of the accepted notifications |
| `unexpected` | terminal, but not the status its mode implies |
| `receiver_duplicates` | webhook requests the receiver acknowledged more than once for the same notification id |
| `host` | where it ran |

A rejected request whose transaction actually committed (the connection broke
after the commit) is delivered too but is not in the accepted set, so
`receiver_unique` can be slightly above `delivered`.
