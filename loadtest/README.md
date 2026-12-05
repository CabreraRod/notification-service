# Load test

k6 sends `POST /v1/notifications` at a constant rate; every notification goes
to the fake receiver in `mode=ok`. Results for each run are recorded in
`loadtest/results/`.

```sh
docker compose up -d --build
docker compose --profile loadtest run --rm -e RUN_ID=r1 -e RATE=200 -e DURATION=2m k6 run /loadtest/script.js
```

k6 reports the API side (request rate, `http_req_duration` p50/p99, failures).
End-to-end delivery latency (accepted → delivered) comes from Postgres, for the
notifications of that run only:

```powershell
Get-Content loadtest/report.sql | docker compose exec -T postgres psql -U notif -v run=r1
```

Right after k6 finishes, record the worker's dispatch consumer lag until the backlog is
gone (`sh loadtest/lag.sh > loadtest/results/r1.lag.txt`, from Git Bash or WSL on
Windows). k6 allows up to 2,000 VUs by default (`-e MAX_VUS=...`), so at high rates
the server, not k6, is the limit.

Use a new `RUN_ID` for every run. Numbers depend on the machine and on the
Docker Desktop resource limits, so each results file records both.

## Head-of-line benchmark

Measures what a receiver that hangs does to everyone else's deliveries.
`loadtest/hol.js` sends two kinds of webhook at fixed rates:

- **healthy**: `HEALTHY_RATE`/s (default 100) to `mode=ok`, answered at once;
- **hanging**: the given rate to `mode=timeout`, which holds each request for
  30 s, so the worker gives up at its 5 s timeout and sends it to the retry
  tiers.

Notifications are spread across partitions by id, not by receiver, so both
kinds share every partition. The result is the healthy traffic's end-to-end
latency and throughput (`loadtest/hol_report.sql`).

`loadtest/hol.sh` does one run on a fresh stack: `down -v`, `up --build` under
the fixed project name `holbench`, one warm-up notification, k6 for `DURATION`
(default 60s) on the compose network, then it waits until every healthy
notification is delivered. Files go to `loadtest/results/hol/`, with the host
CPU load sampled every 5 s while k6 runs (Windows only). To compare two
commits under the same conditions, check the old one out in a worktree:

```sh
git worktree add ../ns-before <commit>
bash loadtest/hol.sh before 5 ../ns-before   # 100/s healthy + 5/s hanging, old code
bash loadtest/hol.sh after 5                  # same, this checkout
```
