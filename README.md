# notification-service

[![CI](https://github.com/CabreraRod/notification-service/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/CabreraRod/notification-service/actions/workflows/ci.yml)

A notification delivery service in Go. An HTTP API accepts notifications, a
**transactional outbox** in Postgres feeds **Kafka** (Redpanda), and workers
deliver them to **HMAC-signed webhooks** and **email**. Failures go through
**tiered retries with backoff** to a **dead-letter queue**. Every notification
is one **trace** across all services, with Prometheus metrics and a Grafana
dashboard.

The point of the project is how it behaves when things fail. That behaviour is
backed by tests and by a measured chaos run and load test, both below.

## See it run

Recorded against the real `docker compose up` stack ([how](docs/demo/README.md)).
Idempotent submit, a retry, a permanent failure, then the worker is killed while
300 notifications are accepted, and all 300 are delivered after it restarts:

![Terminal demo](docs/demo/out/demo.gif)

The same system in Grafana, Jaeger (one trace: API → relay → failed attempt →
retry → success) and the Mailpit inbox:

![Dashboards demo](docs/demo/out/dashboards.gif)

MP4 versions: [terminal](docs/demo/out/demo.mp4), [dashboards](docs/demo/out/dashboards.mp4).

## Architecture

![Architecture: client → api → Postgres (notification + outbox) → relay → notifications.dispatch → worker → webhook or SMTP; failures go to retry tiers or the DLQ](docs/diagrams/architecture.png)

| Binary | Role |
|---|---|
| `cmd/api` | Validates requests. Writes the notification and its outbox row in one transaction. Serves status and attempt history. |
| `cmd/relay` | Publishes outbox rows to Kafka and marks them published only after the broker ack. If Kafka is down, a batch fails after 30 s and rolls back instead of holding its transaction open. Several can run side by side (`FOR UPDATE SKIP LOCKED`). |
| `cmd/worker` | Consumes dispatch and retry topics. Claims each attempt idempotently, delivers it, and routes failures. |
| `cmd/fakereceiver` | Webhook target with failure modes, used by the tests, the chaos run and the load test. |
| `cmd/notifyctl` | CLI for trying the stack by hand: send, follow, burst, metrics, or all of it from a full-screen menu ([docs](docs/api.md#notifyctl)). |

### One notification, step by step

A webhook whose receiver answers `500` once. The API answers `202` as soon as
the notification and its outbox row are committed; everything after that is
asynchronous. Each attempt is claimed in Postgres before it is sent and
completed after, so a duplicate Kafka message can't start a second one.

![Sequence: POST, outbox insert, relay publish, attempt 1 fails with 500, retry.1 after 10s, attempt 2 gets 2xx, GET shows delivered](docs/diagrams/sequence-retry.png)

### Status lifecycle

The `status` that `GET /v1/notifications/{id}` returns. `delivered` and `dead`
are final; a dead notification also has a copy in `notifications.dlq` with the
last error.

![Status lifecycle: accepted → delivering → delivered, retrying (back to delivering after 10s, 1m, 10m) or dead](docs/diagrams/status-lifecycle.png)

The diagrams are images exported from Whimsical; [docs/diagrams](docs/diagrams/README.md)
says how to update them.

Design and decisions: [design spec](docs/superpowers/specs/2026-12-04-notification-service-design.md),
[ADR-0001 outbox + Kafka](docs/adr/0001-outbox-and-kafka-vs-postgres-queue.md),
[ADR-0002 at-least-once + idempotency](docs/adr/0002-at-least-once-and-idempotency.md),
[ADR-0003 retry topics](docs/adr/0003-retry-topics-vs-in-process-retries.md).

## Guarantees

| Guarantee | How | Evidence |
|---|---|---|
| No accepted notification was lost in any failure mode tested, under the durability assumptions below | The notification and its outbox row commit together. The relay marks a row published only after the broker ack. Offsets are committed only after processing. A failure is published to its retry tier or DLQ before the status changes. | Chaos run: 8,987 accepted under 6 injected faults, **0 lost** ([report](chaos/last-run.json)). `TestE2E_RelayRestart_NoLoss`, `TestCrashAfterClaim_RedeliveryCompletes`, `TestCrashAfterRetryPublish_BeforeComplete`. |
| Retrying a POST is safe | `Idempotency-Key` is unique. The same body returns the original (`200`, `Idempotent-Replayed: true`); a different body returns `422`. Concurrent duplicates resolve to one row. | `TestCreate_ConcurrentSameKey` (20 concurrent requests → 1 row), `TestCreate_SameKeyDifferentHash_Conflict` |
| Duplicate Kafka messages don't cause duplicate attempts | Each message names its attempt number. A conditional `UPDATE` claims it only if that attempt is the next one. | `TestE2E_DuplicateDispatch_NoDoubleDelivery`, `TestDuplicateDispatchWhileRetrying_NoSecondChain` |
| Receivers can dedupe and authenticate | `X-Notification-Id` is the same on every retry. `X-Signature` is an HMAC-SHA256 over `timestamp.body`, and `X-Timestamp` lets receivers reject old requests. Emails carry a stable `Message-ID`. | `TestSign_KnownVector` (vector computed with `openssl`), `TestVerify_*`, `TestSender_SendsSignedRequest` |
| Failures are classified, retried with backoff, then dead-lettered | Webhook 5xx, 408, 429, timeouts and connection errors are retried, as are SMTP 4xx. Other 3xx/4xx and SMTP 5xx are permanent. Retries go through tiers at 10s, 1m and 10m with ±20% jitter, so 4 attempts at most. The DLQ message carries the error. | `TestClassify` (webhook, email), `TestE2E_RetryThenSuccess`, `TestE2E_AlwaysFailing_EndsInDLQ`, `TestE2E_Permanent400_DeadAfterOne` |

### Durability assumptions

The guarantee above is only as strong as the two stores under it. "Acked" and
"committed" must mean "survives a crash":

| Layer | Setting | Local compose stack |
|---|---|---|
| Postgres | `synchronous_commit=on`, `fsync=on` | Yes: Postgres defaults, checked with `pg_settings`. A commit returns after its WAL is flushed to disk. |
| Producers (relay, worker) | `acks=all`, idempotent writes | Yes: set explicitly in `kafka.NewProducer`, checked by `TestNewProducer_DurabilitySettings`. |
| Kafka replication | replication factor ≥ 3, `min.insync.replicas` ≥ 2 | **No.** One Redpanda broker, every topic at RF=1. Losing that broker's disk loses whatever is in Kafka. |
| Kafka fsync before ack | write caching off | **No.** `--mode=dev-container` turns on Redpanda write caching: a record is acked when it is in memory and flushed within 100 ms (`flush.ms`) or 256 KiB (`flush.bytes`). A broker crash inside that window can lose acked records. |

What was actually tested: the chaos run kills the worker and the relay with
SIGKILL, stops the worker with SIGTERM, and **restarts** Postgres and Redpanda
cleanly. It has not killed Redpanda or Postgres with SIGKILL, pulled power, or
lost a disk. So "0 lost" holds for process crashes of the service and clean
restarts of its dependencies, on this single-node stack. A production setup
needs RF=3, `min.insync.replicas=2` and write caching off (or accepting its
window), plus Postgres with a synchronous standby if losing the primary's disk
must not lose commits.

### Not guaranteed

- **Exactly-once delivery to receivers.** If a receiver processes a request but
  the response is lost (timeout, crash, network split), the sender cannot know
  whether it arrived. Sending again risks a duplicate; giving up risks a loss.
  This service sends again. Receivers must dedupe on `X-Notification-Id`. In
  chaos runs, where workers are killed and restarted, the receiver got 2
  duplicate deliveries out of 8,735 in one run and none in the two latest
  (8,812 and 8,784 delivered).
- **Ordering.** Notifications are not ordered relative to each other. A retried
  notification can arrive after a newer one.
- **Isolation between receivers.** Notifications are spread across partitions
  by id, not by receiver. Each partition delivers up to
  `WORKER_PARTITION_CONCURRENCY` records at once (default 8), so one receiver
  that hangs until the 5 s timeout no longer blocks everything behind it. But
  when hanging records fill all of a partition's slots, healthy notifications
  on that partition wait: with 12 partitions, 8 slots and the 5 s timeout, that
  starts at about 19 hanging notifications/s (12 × 8 / 5). Measured with 100
  healthy/s: 5 hanging/s leaves healthy delivery unaffected (p99 134 ms), but
  30 hanging/s pushes the healthy median to 16.5 s (see "Measured"). There is
  no per-receiver circuit breaker.
- **Surviving a broker failure.** The local stack runs one Redpanda broker
  with replication factor 1 and write caching on (see the durability
  assumptions above). It is a development setup, not a durable one.
- **Inbox delivery for email.** "Delivered" means the SMTP server accepted the
  message. Bounces are not tracked.
- **Safe webhook targets.** Recipients can be any `http(s)` URL, including
  internal addresses. There is no SSRF protection, so don't expose the API to
  untrusted callers as is.
- **Multi-tenancy.** There is one static API key and one shared webhook secret,
  with no per-tenant keys or rate limits (see the v2 roadmap below).
- **Production secrets or TLS.** The keys and passwords in `docker-compose.yml`
  are development defaults.

## Run it

Requires Docker with Compose v2. Nothing else: no cloud accounts, no local Go
toolchain.

```sh
docker compose up --build
```

This starts Postgres, Redpanda, Mailpit, Jaeger, Prometheus, Grafana, the API, the
relay, the worker and the fake receiver. Migrations and Kafka topics are created on
startup.

| What | Where |
|---|---|
| API (key `dev-api-key`) | http://localhost:8080 |
| API docs (Swagger UI) | http://localhost:8080/docs |
| Grafana dashboard (anonymous read-only) | http://localhost:3000 |
| Jaeger traces | http://localhost:16686 |
| Prometheus | http://localhost:9090 |
| Mailpit inbox | http://localhost:8025 |
| Fake webhook receiver | http://localhost:8090 (`/stats`, `/reset`) |

**Every credential in this repository is a development placeholder.** None of them
is used anywhere else, and none protects anything outside your local stack:

| Credential | Value | Where |
|---|---|---|
| API key | `dev-api-key` | `docker-compose.yml`, `.env.example`, examples below, `loadtest/script.js` |
| Webhook signing secret | `dev-webhook-secret` | `docker-compose.yml`, `.env.example` |
| Postgres user / password | `notif` / `notif` | `docker-compose.yml`, `.env.example` |
| Grafana admin | `admin` / `admin` (Grafana's own default) | not set in this repository |
| Integration tests | `e2e-api-key`, `e2e-webhook-secret` | `test/e2e/harness.go` |

The binaries have no built-in fallback: `API_KEY`, `WEBHOOK_SECRET` and
`DATABASE_URL` are required, and a binary refuses to start without them. To run
anywhere but your own machine, supply your own values through the environment.
The compose ports are published on the host, so don't run this stack as is on a
machine reachable from a network you don't trust.

```sh
# Submit a webhook notification: 202 the first time; 200 + Idempotent-Replayed: true
# if you repeat it; 422 if you reuse the key with a different body.
curl -i -X POST localhost:8080/v1/notifications \
  -H "Authorization: Bearer dev-api-key" \
  -H "Idempotency-Key: order-123" \
  -H "Content-Type: application/json" \
  -d '{"channel":"webhook","recipient":"http://fakereceiver:8090/hook","payload":{"hello":"world"}}'

# Status and every delivery attempt.
curl localhost:8080/v1/notifications/<id> -H "Authorization: Bearer dev-api-key"

# Email: payload needs "subject" and "body". It shows up in Mailpit.
curl -X POST localhost:8080/v1/notifications \
  -H "Authorization: Bearer dev-api-key" -H "Idempotency-Key: welcome-1" \
  -d '{"channel":"email","recipient":"user@example.com","payload":{"subject":"Welcome","body":"Hi!"}}'
```

To see the failure paths, point a webhook at the fake receiver with a mode:

| Recipient | Result |
|---|---|
| `http://fakereceiver:8090/hook?mode=fail_first&n=1` | 500 once, retried after about 10s, then `delivered` |
| `http://fakereceiver:8090/hook?mode=400` | permanent error: `dead` after one attempt, message on `notifications.dlq` |
| `http://fakereceiver:8090/hook?mode=500` | retried through all tiers (~11 min), then `dead` |
| `http://fakereceiver:8090/hook?mode=timeout` | hangs past the 5s client timeout: retried |

Then follow it in Jaeger: one trace shows the API request, the relay's publish,
each attempt and each outbound HTTP call. Logs are JSON with `trace_id` and
`notification_id`.

Every endpoint, header, status code and error is in the
[API reference](docs/api.md). The same API is described in OpenAPI 3.0 in
[`openapi/openapi.yaml`](openapi/openapi.yaml); the running API serves it at
`/openapi.yaml` and renders it with Swagger UI at
[localhost:8080/docs](http://localhost:8080/docs), where **Authorize** takes the
key (`dev-api-key`) and **Try it out** sends real requests.

### Try it with notifyctl, step by step

`notifyctl` wraps the same requests: send, follow a notification through its
retries, send a burst and check none got lost, read the metrics. It runs inside
the compose network, so Docker is still all you need. Every flag and command is
in the [notifyctl reference](docs/api.md#notifyctl).

![notifyctl: each command and menu section, and the service it talks to (API, Prometheus or the fake receiver)](docs/diagrams/notifyctl.png)

**Prefer a menu?** Run `notifyctl` with no command in a terminal and it opens a
full-screen menu: pick a section with ↑/↓ or its number, Enter to open it, Esc
to go back, q to quit. Each section is one of the steps below: send a webhook in
any fake-receiver mode and watch it retry, send an email, look up the last
notification, run a burst with a progress bar, read the metrics, check or reset
the fake receiver. The stack's health and its counters stay at the top and
bottom, refreshed every 5 s.

```sh
docker compose run --rm notifyctl   # or, with Go: go run ./cmd/notifyctl
```

```
 notifyctl   ● API http://localhost:8080   ● receiver   ● Prometheus
╭──────────────────────────────╮╭─────────────────────────────────────────────────────────╮
│ ▸ 1  Send a webhook          ││ Send a webhook                                          │
│   2  Send an email           ││ Pick how the fake receiver answers, then watch the      │
│   3  Look up a notification  ││ notification through its retries.                       │
│   4  Burst                   ││                                                         │
│   5  Metrics                 ││   15:17:40  accepted                                    │
│   6  Fake receiver           ││   15:17:41  retrying    #1 retryable_error 500  23ms    │
│                              ││   15:17:51  delivered   #2 success         200   2ms    │
╰──────────────────────────────╯╰─────────────────────────────────────────────────────────╯
 accepted 116  ·  delivered 115  ·  dead 1  ·  consumer lag 0  ·  p50 183ms  p99 27.8s
 enter again · esc back to menu · ctrl+c quit
```

The steps below do the same with commands, which is what you want in scripts.

**1. Start the stack** and wait until every service is healthy:

```sh
docker compose up --build -d --wait
```

**2. Make a shortcut**, so the steps below read `notifyctl …` instead of
`docker compose --progress quiet run --rm notifyctl …` (`--progress quiet`
hides Compose's container lines). Run it in the repository folder:

```powershell
# PowerShell
function notifyctl { docker compose --progress quiet run --rm notifyctl @args }
```

```sh
# bash / zsh
notifyctl() { docker compose --progress quiet run --rm notifyctl "$@"; }
```

With Go installed you can skip Docker for the CLI itself: `go run ./cmd/notifyctl …`
from the host reaches the same stack on `localhost`.

**3. Check that the API is up:**

```
$ notifyctl health
healthz 200  readyz 200
```

**4. Send a notification and follow it.** Without options it goes to the fake
receiver, which answers 200:

```
$ notifyctl send --follow
HTTP 202  key notifyctl-dca43333-…  id 08bb3462-…  status accepted
  16:32:10  accepted
  16:32:11  delivered   #1 success         200      2ms  16:32:10
```

**5. Watch a retry.** `--mode` tells the fake receiver how to answer. With
`fail_first` it returns 500 once, the worker retries about 10 s later, and the
second attempt succeeds:

```
$ notifyctl send --mode fail_first --follow
  16:32:14  accepted
  16:32:15  retrying    #1 retryable_error 500      1ms  16:32:14  HTTP 500
  16:32:23  delivered   #2 success         200      1ms  16:32:23
```

**6. Watch a permanent failure.** A 400 is not retried: the notification goes
straight to `dead` and onto the DLQ, and `notifyctl` exits 1:

```
$ notifyctl send --mode 400 --follow
  16:32:27  dead        #1 permanent_error 400      0ms  16:32:26  HTTP 400
```

The other modes are `500` and `timeout`: both retry through every tier, which
takes about 11 minutes before `dead`. Look at any notification again later with
`notifyctl status <id>`.

**7. Try idempotency.** Send twice with the same key and the same payload: the
second answer is the original notification, not a new one. Change the payload
and the key is refused:

```
$ notifyctl send --key order-42 --payload '{"order":42}'
HTTP 202  key order-42  id 1b77991f-…  status accepted
$ notifyctl send --key order-42 --payload '{"order":42}'
HTTP 200  replayed  key order-42  id 1b77991f-…  status delivered
$ notifyctl send --key order-42 --payload '{"order":43}'
HTTP 422  Idempotency-Key: this key was already used with a different request body  key order-42
```

**8. Send an email.** It lands in Mailpit at http://localhost:8025:

```
$ notifyctl send --channel email --to user@example.com --subject Welcome --body "Hi there"
HTTP 202  key notifyctl-8492086e-…  id 9cc21b4a-…  status accepted
```

**9. Send a burst and check nothing got lost.** `burst` sends them all at once,
waits until each one is `delivered` or `dead`, and compares the result with
what the mode predicts:

```
$ notifyctl burst 100
sending 100 to http://fakereceiver:8090/hook?mode=ok ...
  16:32:41  delivered 0/100  dead 0  in flight 100
  16:32:42  delivered 100/100  dead 0  in flight 0

sent 100, accepted 100, rejected 0, delivered 100, dead 0, in flight 0
as expected: all delivered
```

Then ask the receiver what it got. Duplicates are allowed (delivery is at least
once), but there should be none here. `notifyctl receiver reset` clears the
counters before a new run:

```
$ notifyctl receiver stats
received 103  unique 103  duplicates 0
```

**10. Read the metrics** that Prometheus collected. It scrapes every 5 s, so
wait a few seconds after sending:

```
$ notifyctl metrics
             accepted  delivered       dead
webhook           104        103          1
email               1          1          0
total             105        104          1

attempts   success 104  retryable_error 1  permanent_error 1
consumer lag  0
end to end (last 5 min)  p50 172ms  p99 250ms
```

The same numbers are in Grafana (http://localhost:3000), and each notification
is one trace in Jaeger (http://localhost:16686).

**11. Use it in scripts.** The exit code says how it went: 0 ok, 1 rejected or
`dead`, 2 usage error, 3 unreachable or timed out. `--json` prints only JSON on
stdout:

```powershell
# PowerShell
$id = (notifyctl --json send | ConvertFrom-Json).id
notifyctl follow $id
if ($LASTEXITCODE -ne 0) { "not delivered" }
(notifyctl --json burst 20 | ConvertFrom-Json).ok   # True when all 20 were delivered
```

```sh
# bash / zsh
notifyctl burst 50 > /dev/null && echo "all 50 delivered"
notifyctl send --mode 400 --follow > /dev/null || echo "exit $?: ended dead"
```

**12. Stop the stack** when you are done:

```sh
docker compose down
```

## Verifying a webhook

```
X-Notification-Id: 6f1c7a52-6a4e-4d3b-9a43-6f43a8a39c11
X-Timestamp: 1700000000
X-Signature: sha256=<hex HMAC-SHA256(secret, "<X-Timestamp>.<raw body>")>
```

Compute the HMAC over the **raw** body bytes before parsing them, compare it in
constant time, and reject timestamps far from your clock (the fake receiver
allows ±5 minutes). Then dedupe on `X-Notification-Id`. In Go, this repo's
helper does all of it:

```go
err := webhook.Verify(secret, r.Header.Get("X-Timestamp"), r.Header.Get("X-Signature"),
    rawBody, time.Now(), 5*time.Minute)
```

## Measured

All numbers below come from runs recorded in this repo. They depend on the
machine: an Intel Core i7-1365U laptop (10 cores / 12 threads, 31.3 GB RAM,
Windows 11), with Docker Desktop on WSL2 limited to 12 CPUs and 16.4 GB. Every
service ran on that one machine, as one instance each.

**Chaos run** ([report](chaos/last-run.json), [how](chaos/README.md)). It sent 3
minutes of load at 50 notifications/s (9,000 scheduled, 9,000 sent) while it:
- killed the worker (SIGKILL) twice,
- stopped the worker gracefully (SIGTERM, like a deploy) once,
- killed the relay,
- restarted Postgres,
- restarted Redpanda.

| Accepted | Lost | Delivered | Dead (all expected) | Receiver duplicates | Rejected |
|---|---|---|---|---|---|
| 8,987 | **0** | 8,784 | 203 | 0 | 13 |

- **Every accepted notification was terminal** 27 s after the load stopped.
- **All 13 rejected requests got an HTTP 500**, at t+1m9s, just after the
  Postgres restart at t+1m8s. They were never accepted.
- **No duplicates this time.** The previous run, before per-partition
  concurrency, had 2 out of 8,735. Duplicates remain possible (at-least-once);
  whether a run sees any depends on where the kills land.

**Load test** (k6, 2 minutes per rate, run one after another on a fresh stack).
[Latest results, method and raw outputs](loadtest/results/2026-12-05.md); earlier
series on the one-record-at-a-time consumer in [2026-12-04](loadtest/results/2026-12-04.md).
The laptop was shared (host CPU 55–77% on average during the runs), so read
these as this-laptop-today, not as capacity:

| Target rate | Achieved | API p50 / p99 | End-to-end p50 / p99 (accepted → delivered) | Delivery rate |
|---|---|---|---|---|
| 200/s | 200.0/s | 7.0 / 26.7 ms | 21 ms / 145 ms | 200.0/s |
| 300/s | 300.0/s | 7.8 / 17.1 ms | 20 ms / 90 ms | 299.9/s |
| 400/s | 400.0/s | 7.7 / 17.0 ms | 20 ms / 80 ms | 400.0/s |
| 800/s | 797.6/s | 9.2 / 203 ms | 266 ms / 13.2 s | 737.9/s |

What the runs show:
- **No failed request and no lost notification** at any rate.
- **One worker keeps up with 400/s** with no backlog. At 800/s it falls behind
  during the load and the backlog drains within about 16 s after it stops.
- **The old ceiling was the consumer.** With one record at a time per partition,
  the same worker delivered about 260–330/s and end-to-end latency at 400/s was
  18–22 s. Per-partition concurrency removed that limit.
- **Limits not found:** no rate above 800/s was run, so neither the API's nor the
  worker's limit on this code is known.

**Head-of-line benchmark** ([results, method and raw outputs](loadtest/results/2026-12-05-head-of-line.md)).
100 healthy webhooks/s plus webhooks to a receiver that hangs past the 5 s
timeout, for 60 s, on a fresh stack. It compares the consumer before
per-partition concurrency (one record at a time per partition, commit
`0d5b4ed`) with the current one (8 at a time). The healthy traffic's
end-to-end latency:

| Hanging/s | Before: p50 / p99 | After: p50 / p99 | Healthy backlog gone after the load |
|---|---|---|---|
| 0 | 63 ms / 133 ms | 51 ms / 131 ms | at once, both |
| 5 | 43.3 s / 110.2 s | 54 ms / 134 ms | 149 s before, 1 s after |
| 30 | 391.9 s / 771.2 s | 16.5 s / 44.5 s | 842 s before, 53 s after |

5/s is above the old limit (12 partitions / 5 s ≈ 2.4/s) and below the new one
(≈ 19/s); 30/s is above both. One run per cell on the same shared laptop.

Not measured: more workers or partitions, a receiver with real latency, or a
dedicated machine.

## Trade-offs

- **Polling relay instead of CDC.** It's simple to run, but it adds up to one
  poll interval (100 ms) of latency, and a crash can republish a batch, which
  consumers absorb. CDC (Debezium) is a v2 option.
- **Kafka instead of a Postgres queue.** It adds moving parts, but scales
  consumers, makes retries and the DLQ topics you can inspect, and keeps
  polling load off the database. ADR-0001 covers when a Postgres-only queue
  would be the better choice.
- **Coarse retry tiers.** Every message in a tier waits about the same delay,
  which keeps each tier a simple FIFO. Per-message delays would need a
  scheduler.
- **At-least-once, not exactly-once.** Receivers pay for it by deduplicating.
  This is the honest contract for HTTP delivery.
- **Bounded concurrency per partition.** Up to 8 records of a partition run at
  once; records with the same notification id still run one after another.
  Records finish out of order, so the committed offset is a watermark: the end
  of the contiguous run of finished records, never past an unfinished one. That
  is more code than one record at a time, in exchange for a slow receiver not
  holding up the rest of its partition: with 5 hanging notifications/s, the
  healthy median went from 43 s to 54 ms. A per-host circuit breaker is still
  v2.

## v2 roadmap

Not built, and the v1 design leaves room for each:

- multi-tenant API keys and per-tenant rate limiting
- templates and user preferences
- more channels (push, SMS)
- a CDC-based outbox
- a per-receiver circuit breaker
- an admin endpoint to inspect and replay the DLQ
- SSRF protection for webhook targets
- per-tenant webhook secrets

## Tests

```sh
go test ./...                      # unit tests
go test -tags=integration ./...    # + integration and end-to-end (Docker; Testcontainers starts Postgres, Redpanda, Mailpit)
go run ./chaos                     # chaos run against `docker compose up` (see chaos/README.md)
```

On Docker Desktop for Windows, parallel packages starting containers at once can make
Testcontainers fail with "failed to create Docker provider"; `-p 2` avoided it here.

| Kind | Where | What it covers |
|---|---|---|
| Unit | `internal/...`, `cmd/...` | validation, request hashing, signing, classification, backoff, routing, the processor's ordering, metrics, the Kafka message format, each binary's configuration; notifyctl's clients, follow and burst, flags and exit codes |
| Contract | `internal/api` | every API route is in `openapi/openapi.yaml`, and every response it documents is produced by the real handlers and matches its schema (on a fake store, and with `-tags=integration` on real Postgres) |
| Integration | `internal/api`, `internal/store`, `internal/outbox`, `internal/dispatch`, `internal/kafka`, `internal/delivery/email` | real Postgres, Redpanda and Mailpit: idempotency races, SKIP LOCKED, crash scenarios, consumer commit and resume, consumer lag |
| End to end | `test/e2e` | the whole pipeline in-process: happy path, retry then success, DLQ, permanent failure, duplicate dispatch, relay restart with 100 notifications, a hanging receiver not delaying healthy ones, email, one trace across services, and the same pipeline driven through notifyctl's client |

CI (`.github/workflows/ci.yml`) runs lint, unit and integration tests with `-race`,
and builds the images on every push and pull request.

## Layout

```
cmd/{api,relay,worker,fakereceiver,notifyctl}   binaries
internal/api            HTTP handlers, validation, auth, the docs routes
openapi/                the OpenAPI spec, embedded in the API
internal/cli            notifyctl's clients (API, fake receiver, Prometheus), follow and burst
internal/tui            notifyctl's full-screen menu, on the same clients
internal/store          Postgres access: create (idempotent), claim, complete
internal/outbox         outbox enqueue, relay, lag collector
internal/kafka          topics, publisher, consumer lag
internal/dispatch       processor, consumer, retry/DLQ routing, not-before waits
internal/retry          backoff policy
internal/delivery/{webhook,email}   channels and their failure classification
internal/telemetry      tracing, logging, metrics
internal/worker         worker wiring (shared by cmd/worker and the e2e tests)
migrations/             SQL schema
deploy/                 Prometheus and Grafana provisioning
chaos/  loadtest/       fault-injection run and k6 load test, with recorded results
docs/adr/               architecture decision records
docs/diagrams/          architecture, sequence, status and notifyctl diagrams
```
