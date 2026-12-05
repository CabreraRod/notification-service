# Head-of-line benchmark — 2026-12-05

What a receiver that hangs does to the deliveries of healthy receivers, before
and after per-partition concurrency (`fix/consumer-head-of-line`, merged in
8efea3f).

## Setup

- **Machine:** Intel Core i7-1365U (10 cores / 12 threads), 31.3 GB RAM, Windows 11 Pro.
- **Docker:** Docker Desktop on WSL2, 12 CPUs and 16.4 GB (`docker info`).
- **Not a dedicated machine.** Another Docker project (11 containers) shared the
  Docker VM, and desktop applications were open. Host CPU load sampled every 5 s
  while k6 ran (`*.host.txt`):

  | Run | 0/s hanging | 5/s hanging | 30/s hanging |
  |---|---|---|---|
  | before | avg 40%, max 68% | avg 48%, max 71% | avg 58%, max 71% |
  | after | avg 43%, max 64% | avg 53%, max 77% | avg 64%, max 83% |

- **Commits:** *before* = `0d5b4ed` (one record at a time per partition);
  *after* = `65acc6f` (up to 8 records at once per partition, same notification
  id one at a time). The commits in between change config validation, the
  relay's publish timeout (only matters while Kafka is down), acks (already
  the default) and metrics; none of them is on the delivery path measured here.
- **Load:** `loadtest/hol.sh`, one run per cell, each on a fresh stack
  (`down -v`, `up --build`), before and after back to back for each rate:
  - 100 healthy notifications/s to `mode=ok` and 0, 5 or 30 hanging
    notifications/s to `mode=timeout` (held 30 s; the worker times out at 5 s),
    for 60 s;
  - 12 dispatch partitions, one worker, compose defaults otherwise.
- **Measured:** the healthy notifications only, accepted → delivered, from
  Postgres. Raw files: `loadtest/results/hol/<before|after>-h<rate>.{k6,sql,host}.txt`.

## Results (healthy traffic)

| Hanging/s | Code | E2E p50 | E2E p95 | E2E p99 | E2E max | Within 1 s | Delivered/s | Last healthy delivered |
|---|---|---|---|---|---|---|---|---|
| 0 | before | 63 ms | 118 ms | 133 ms | 193 ms | 100% | 99.9 | 0 s after load |
| 0 | after | 51 ms | 118 ms | 131 ms | 177 ms | 100% | 99.8 | 1 s after load |
| 5 | before | 43.3 s | 93.8 s | 110.2 s | 149.2 s | 0.4% | 28.7 | 149 s after load |
| 5 | after | 54 ms | 119 ms | 134 ms | 1.4 s | 99.9% | 100.0 | 1 s after load |
| 30 | before | 391.9 s | 705.7 s | 771.2 s | 840.5 s | 0.2% | 6.7 | 842 s after load |
| 30 | after | 16.5 s | 35.1 s | 44.5 s | 52.0 s | 6.0% | 53.6 | 53 s after load |

- **Delivered/s** is healthy notifications delivered divided by the time from the
  first acceptance to the last delivery; below 100/s the backlog outlived the
  60 s of load.
- In every run, all 6,000–6,001 healthy notifications were delivered and no
  API request failed (`http_req_failed` 0.00% in every `*.k6.txt`).

## Reading

- **No hanging traffic:** the same, within noise. The concurrency costs nothing
  when there is nothing to wait for.
- **5 hanging/s:** above the old limit of about 2.4/s (12 partitions / 5 s
  timeout) and below the new one of about 19/s (12 × 8 / 5 s). Before, healthy
  notifications waited behind the hanging ones: median 43 s. After, the healthy
  traffic is unaffected (p99 134 ms, against 131 ms with no hanging traffic).
- **30 hanging/s:** above both limits. Both degrade; the fix degrades far less
  (median 16.5 s against 6.5 min, backlog gone 53 s after the load against
  14 min). Per-partition concurrency raises the limit; it does not remove it.
  A per-receiver circuit breaker would.

The limits (2.4/s and 19.2/s) are arithmetic from the configuration. The runs
agree with them: 5/s broke only the old code, 30/s broke both. One run per cell
on a shared machine: read the large gaps as real and the small ones (the 0/s
row) as noise.
