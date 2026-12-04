# Notification Delivery Service — Design

**Date:** 2026-12-04
**Status:** Approved
**Working name:** `notification-service` (rename freely)

## 1. Intent

A portfolio project for senior backend roles. It's a small but complete Go service that takes notifications over HTTP and delivers them reliably through a webhook channel (and an email channel). The project has to show, with code, tests and measured numbers, how a senior engineer designs for failure, using the transactional outbox, at-least-once delivery with idempotent consumers, retries with backoff, a dead-letter queue, and full observability.

The repo is read by recruiters and interviewers. A finished, well-explained core is worth more than a broad, half-done platform. Every claim in the README has to come from a test or a measurement.

## 2. Goals

- HTTP API to submit a notification with an `Idempotency-Key`, and to query its status and delivery attempts.
- Transactional outbox in Postgres, with a relay that publishes to Kafka (Redpanda locally).
- Workers that consume from Kafka and deliver:
  - **Webhook** (real HTTP POST, HMAC-signed).
  - **Email** over SMTP to Mailpit locally (a real protocol and a fake inbox).
- At-least-once delivery. Duplicate effects are prevented on our side and receivers get a stable ID so they can dedupe.
- Retries with exponential backoff and jitter through tiered retry topics, then a DLQ.
- Observability: OpenTelemetry traces propagated through Kafka headers, Prometheus metrics, a provisioned Grafana dashboard, and structured logs.
- One command to run everything: `docker compose up`.
- Integration tests with Testcontainers, a chaos test, and a k6 load test whose results go in the README.
- CI on GitHub Actions: lint, unit and integration tests.

## 3. Non-goals (v1)

- Multi-tenancy, per-tenant API keys and per-tenant rate limiting. (The v2 path is noted in §10.)
- Templates, user preferences, scheduling, push and SMS channels.
- UI or dashboard beyond Grafana.
- CDC-based outbox (Debezium). We use a polling relay instead.
- Exactly-once delivery to external endpoints. It's impossible, and the README explains why.

## 4. Anti-goals

These would make the project a failure even if it works:

- Features started but not finished, or a README promising what the code doesn't do.
- Frameworks hiding the interesting parts (outbox, retry, idempotency must be readable code).
- Performance or reliability claims with no test or benchmark behind them.
- A setup that takes more than one command or needs cloud accounts.

## 5. Constraints

- Go (current stable), Postgres 16, Redpanda (Kafka API), Mailpit, Prometheus, Grafana, OpenTelemetry collector (or Jaeger all-in-one).
- Runs on a laptop with Docker. No cloud dependencies.
- Code, comments, docs and commits are in English.

## 6. Approaches considered

| Approach | Trade-off | Decision |
|---|---|---|
| **Postgres only** (table as queue, `FOR UPDATE SKIP LOCKED`) | Simplest, one dependency, strong consistency. Doesn't show broker-based messaging, and the outbox becomes pointless. | Rejected. Kept as ADR-0001 alternative. |
| **Postgres + outbox + Kafka** | More moving parts. Shows the canonical "never lose, never double-apply" design that senior interviews probe, and Kafka is a common job requirement. | **Chosen.** |
| **Postgres + Redis Streams** | Lighter than Kafka, but less recognized and has weaker guarantees to explain. | Rejected. |

## 7. Design

### 7.1 Components

One Go module with several binaries:

- `cmd/api`: HTTP API.
- `cmd/relay`: outbox → Kafka publisher.
- `cmd/worker`: Kafka consumer, delivery, retries.
- `cmd/fakereceiver`: a webhook target with configurable latency and failure rate (5xx, 4xx, timeouts), used by tests, chaos runs and load tests.

```
client ──POST──> api ──tx──> Postgres [notifications + outbox]
                                 │
                              relay (poll, SKIP LOCKED)
                                 │
                                 ▼
             Kafka: notifications.dispatch
                                 │
                              worker ──> webhook / SMTP
                                 │ retryable failure
                                 ▼
   notifications.retry.1 → .retry.2 → .retry.3 → notifications.dlq
```

### 7.2 Data model (Postgres)

- `notifications`: `id uuid pk`, `idempotency_key text unique`, `request_hash text`, `channel text` (`webhook` | `email`), `recipient text` (URL or address), `payload jsonb`, `status text`, `attempt_count int`, `created_at`, `updated_at`.
- `outbox`: `id bigserial pk`, `notification_id uuid`, `topic text`, `payload bytea/jsonb`, `headers jsonb` (trace context), `created_at`, `published_at null`.
- `delivery_attempts`: `id bigserial`, `notification_id`, `attempt int`, `result text` (`success` | `retryable_error` | `permanent_error`), `http_status int null`, `error text null`, `duration_ms int`, `created_at`.

Status lifecycle: `accepted → delivering → delivered`, or `→ retrying → … → dead`.

### 7.3 API

- `POST /v1/notifications`. Requires the `Idempotency-Key` header. The body has `channel`, `recipient` and `payload`.
  - It inserts into `notifications` and `outbox` in **one transaction**, then returns `202 {id, status}`.
  - The same key with the same body returns the original response (`200`/`202`, same id).
  - The same key with a different body returns `422`.
  - Validation errors return `400`.
- `GET /v1/notifications/{id}` returns the status and attempts.
- `GET /healthz`, `GET /readyz`, `GET /metrics`.
- Auth: one static API key from env (`Authorization: Bearer`). This is enough for v1 and is documented as such.

### 7.4 Relay

- In a loop, it claims a batch of unpublished outbox rows with `FOR UPDATE SKIP LOCKED`, publishes them to `notifications.dispatch` keyed by `notification_id`, waits for the broker ack, and only then sets `published_at`.
- If it crashes between ack and update, it republishes the batch. That duplicate is expected and handled by idempotent consumers. The README says so explicitly.
- Several relay instances are safe (SKIP LOCKED). Published rows are cleaned up after a retention window.
- Metric: outbox lag (oldest unpublished row age, count).

### 7.5 Worker

- A consumer group on `notifications.dispatch` and the retry topics. Offsets are committed **after** processing.
- For each message:
  1. Load the notification. If it's already `delivered` or `dead`, skip it (the idempotency guard).
  2. Mark it `delivering`, attempt delivery, and record a `delivery_attempts` row.
  3. Success → `delivered`.
  4. Retryable failure (5xx, 408, 429, timeout, connection error) → publish to the next retry tier with a `not-before` header, and set the status to `retrying`.
  5. Permanent failure (other 4xx, invalid recipient) or out of tiers → publish to `notifications.dlq` and set it to `dead`.
- Retry tiers are separate topics with increasing delays (e.g. ~10s, ~1m, ~10m, with jitter). A retry consumer pauses the partition until `not-before`. With the first attempt, that makes 4 attempts max (configurable).
- Webhook: `POST` with a 5s timeout and these headers:
  - `X-Notification-Id`: stable, so receivers can dedupe.
  - `X-Timestamp`.
  - `X-Signature`: HMAC-SHA256 over the timestamp and body, with a shared secret.
- Email: SMTP to Mailpit.

### 7.6 Observability

- Traces: API request → outbox row (trace context stored in `headers`) → Kafka headers → worker → outbound HTTP. One trace covers the whole path.
- Metrics (Prometheus):
  - Notifications accepted.
  - Attempts by channel and result.
  - Delivered and dead counts.
  - End-to-end delivery latency histogram (accepted → delivered).
  - API latency.
  - Outbox lag.
  - Consumer lag.
- A Grafana dashboard provisioned from the repo.
- Logs: structured `slog` JSON with `notification_id` and `trace_id`.

### 7.7 Testing and proof

- Unit tests for idempotency rules, retry classification, backoff, and signing.
- Integration tests (Testcontainers: Postgres and Redpanda) for the API → outbox → relay → worker → fakereceiver flow, retries reaching DLQ, and duplicate dispatch messages not causing double delivery.
- **Chaos test** (script, runs against compose):
  - Under load, it kills and restarts the worker and relay, and restarts Postgres or Redpanda once.
  - It asserts that every accepted notification ends `delivered` or `dead` (none lost).
  - It reports the duplicate-delivery count seen by fakereceiver.
- **Load test** (k6): the README reports throughput, API p50/p99, and end-to-end delivery p50/p99, with the hardware it ran on.

### 7.8 Repo layout (suggested)

```
cmd/{api,relay,worker,fakereceiver}
internal/{api,store,outbox,dispatch,delivery/{webhook,email},retry,telemetry,config}
migrations/
deploy/{docker-compose.yml,grafana/,prometheus/,otel/}
loadtest/   chaos/   docs/adr/
```

### 7.9 Docs

- README: problem, architecture diagram (Mermaid), guarantees and what's *not* guaranteed, how to run, measured numbers, trade-offs, and a v2 roadmap.
- ADRs:
  - 0001: outbox + Kafka vs. Postgres queue.
  - 0002: at-least-once delivery and idempotency.
  - 0003: retry topics vs. in-process retries.

## 8. Milestones

1. **M1:** repo scaffold, compose, migrations, API with idempotency, writes to outbox.
2. **M2:** relay and worker, with the webhook happy path end to end, plus fakereceiver.
3. **M3:** retry tiers, DLQ, permanent vs. retryable classification, consumer idempotency, email channel.
4. **M4:** OpenTelemetry, metrics, Grafana dashboard.
5. **M5:** integration tests, chaos test, k6 load test, README with real numbers, ADRs, CI.

Each milestone ends green (tests passing) and committed.

## 9. Left to the builder

- Library choices. Suggestions: `net/http` with Go's built-in routing, `pgx`, `franz-go`, `golang-migrate`, and `sqlc` or hand-written SQL.
- Exact backoff values, batch sizes and metric names.
- Single binary with subcommands vs. separate binaries (layout above is a suggestion).

## 10. v2 path (not built now)

Multi-tenant API keys, per-tenant rate limiting, templates, user preferences, more channels, and a CDC outbox. The v1 design shouldn't block any of these.
