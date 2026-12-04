# Chaos test

Checks the main guarantee: **no accepted notification is lost** while the
processes and dependencies around it crash.

```sh
docker compose up -d --build
go run ./chaos -duration 3m -rate 50 -hardware "<CPU model, RAM>"
```

While it sends `-rate` notifications per second for `-duration`, it injects
these faults (spread across the run):

1. `docker compose kill worker` (SIGKILL), then start it
2. `docker compose kill relay`, then start it
3. `docker compose restart postgres`
4. `docker compose restart redpanda`
5. `docker compose kill worker` again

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
| `rejected_during_faults` | requests that failed (expected while Postgres restarts); not counted as accepted |
| `delivered`, `dead`, `lost` | final status of the accepted notifications |
| `unexpected` | terminal, but not the status its mode implies |
| `receiver_duplicates` | webhook requests the receiver acknowledged more than once for the same notification id |
| `host` | where it ran |

A rejected request whose transaction actually committed (the connection broke
after the commit) is delivered too but is not in the accepted set, so
`receiver_unique` can be slightly above `delivered`.
