# Notification Delivery Service Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A Go service that accepts notifications over HTTP and delivers them at-least-once to webhooks (HMAC-signed) and email. It uses a transactional outbox, Kafka (Redpanda), tiered retry topics, a DLQ and full observability, and the whole stack runs with `docker compose up`.

**Architecture:** The `api` binary writes the notification row and an outbox row in one Postgres transaction. The `relay` binary claims outbox rows with `FOR UPDATE SKIP LOCKED`, publishes them to Kafka, and marks a row published only after the broker acks. The `worker` binary consumes the dispatch and retry topics. A compare-and-set on `(status, attempt_count)` acts as its idempotency guard. After that it delivers, records the attempt, and routes failures to the next retry tier or to the DLQ. `fakereceiver` is the webhook target for tests, chaos runs and load runs.

**Tech Stack:** Go 1.27 (`net/http` ServeMux routing, `log/slog`), `pgx/v5` + hand-written SQL, `golang-migrate`, `franz-go` (`kgo`, `kadm`), `net/smtp`, OpenTelemetry SDK + `otelhttp`, `prometheus/client_golang`, `testcontainers-go` (postgres, redpanda modules), k6, golangci-lint. Compose services: Postgres 16, Redpanda, Mailpit, Jaeger all-in-one (OTLP), Prometheus, Grafana.

**Spec:** `docs/superpowers/specs/2026-12-04-notification-service-design.md`

## Global Constraints

- Go (current stable = 1.27.x on the dev machine); Postgres 16; Redpanda (Kafka API); Mailpit; Prometheus; Grafana; OpenTelemetry collector (or Jaeger all-in-one).
- Runs on a laptop with Docker. No cloud dependencies.
- Code, comments, docs and commits in English. Conventional-commit messages.
- "One command to run everything: `docker compose up`." No other setup step: migrations and topic creation happen inside that command.
- "Frameworks hiding the interesting parts (outbox, retry, idempotency must be readable code)" is an anti-goal. Signing is also hand-written. No ORM, no retry library, no Kafka "exactly-once" wrappers.
- "Never put a number or guarantee in the README that didn't come from a test or a run you actually did; note the hardware for benchmarks."
- "Exactly-once delivery to external endpoints" is a non-goal; the README explains why.
- Test-first where it makes sense; run tests after every task; commit after every task.
- Unit tests: `go test ./...`. Integration tests carry the build tag `integration` and run with `go test -tags=integration ./...` (Docker required).
- Stop at the end of each milestone (M1–M5) with: what was built and how to verify it, key decisions, 3–5 interview Q&As. Wait for a go.
- No GitHub remote, no push.

## Decisions Taken Where the Spec Leaves a Choice (§9)

| Topic | Decision |
|---|---|
| Module path | `notification-service` (rename to `github.com/<owner>/notification-service` when the remote exists) |
| Binaries | Separate binaries under `cmd/`, one Docker image holding all of them; compose picks one with `command:` |
| SQL | Hand-written SQL with pgx; no sqlc (one less tool, SQL visible in review) |
| Migrations | `migrations/*.sql`, embedded via `migrations/embed.go` (for tests), applied in compose by a one-shot `migrate` service (`migrate/migrate` image) |
| Topics | Created at startup by relay and worker via `kadm` (idempotent). `notifications.dispatch` 12 partitions; `notifications.retry.{1,2,3}` 3 partitions each; `notifications.dlq` 1 partition |
| Retry delays | Default `10s,1m,10m`, ±20% jitter, env `RETRY_DELAYS`. Tier count = number of delays → max attempts = 1 + len(delays) = 4 |
| Kafka message | Value `{"notification_id":"<uuid>","attempt":<n>}`; headers `traceparent`/`tracestate`, `not-before` (Unix ms) on retry topics |
| Idempotency guard | Worker claims attempt *n* with a CAS: `status IN ('accepted','retrying') AND attempt_count = n-1`, or `status='delivering' AND attempt_count = n` (re-run after a crash mid-attempt). Anything else → skip and commit the offset |
| Failure ordering | Publish to retry/DLQ topic (await ack) **before** updating status, so a crash in between causes a repeated attempt, never a lost notification |
| Request hash | SHA-256 hex of canonical JSON of `{channel, recipient, payload}` (payload decoded into `any` and re-marshalled → object keys sorted) |
| Idempotent replay | Same key + same hash → `200` with `{id, status}` (current status) and header `Idempotent-Replayed: true`; first request → `202` |
| Signature | `X-Timestamp` = Unix seconds; `X-Signature: sha256=<hex(HMAC-SHA256(secret, timestamp + "." + body))>` |
| Email payload | Must be an object with string fields `subject` and `body`. Webhook payload: any JSON object |
| Tracing backend | Jaeger all-in-one, OTLP gRPC directly (no separate collector) |
| Chaos test | Go program `chaos/` driving `docker compose` via `os/exec` (runs the same on Windows/Linux/macOS) |
| Load test | k6 in compose under profile `loadtest`; end-to-end percentiles computed exactly from Postgres (`updated_at - created_at` of delivered rows for the run) |
| Metric prefix | `notif_` |
| Branch | Rename the commitless `master` to `main` in Task 1 |

## Ports (compose)

api 8080 · relay metrics 9101 · worker metrics 9102 · fakereceiver 8090 · Postgres 5432 · Redpanda 19092 (host) / `redpanda:9092` (internal) · Mailpit SMTP 1025 / UI 8025 · Jaeger UI 16686 / OTLP 4317 · Prometheus 9090 · Grafana 3000.

## Review Focus

1. **The same `Idempotency-Key` sent by two requests at the same time** → exactly one notification row and one outbox row; both responses carry the same id (one `202`, one `200`). Test added to Task 4.
2. **A webhook receiver that hangs or streams a huge body** → the attempt ends at the 5s timeout as `retryable_error`; the response body is read through a 64 KiB cap and never fully buffered. Test added to Task 10.
3. **The worker dies after marking `delivering` but before recording the result** → the redelivered message re-runs attempt *n*, and the notification never stays stuck in `delivering`. Test added to Task 14.
4. **Kafka is unreachable while the relay runs** → no row gets `published_at`; the rows publish once the broker is back. Test added to Task 8.
5. **A malformed or oversized request** (non-JSON, payload not an object, 2 MiB body, missing key) → `400`/`413`, and nothing is written. Test added to Task 5.

---

# M1 — Scaffold, compose, migrations, API with idempotency, outbox writes

### Task 1: Repo scaffold and config

**Files:**
- Create: `go.mod`, `.gitignore`, `.gitattributes` (`* text=auto eol=lf`), `internal/config/config.go`, `internal/config/config_test.go`, `README.md` (stub: one paragraph + "work in progress")
- Modify: `docs/superpowers/specs/2026-12-04-notification-service-design.md:4` (`Draft, pending approval` → `Approved`)

**Interfaces:**
- Produces: `config.String(key, def string) string`, `config.Int(key string, def int) (int, error)`, `config.Duration(key string, def time.Duration) (time.Duration, error)`, `config.Durations(key string, def []time.Duration) ([]time.Duration, error)` (comma-separated), `config.Required(key string) (string, error)`. Each binary builds its own config struct from these in its `cmd/*/main.go`.

- [ ] **Step 1:** `git branch -m main`; `go mod init notification-service`; set `go 1.27` in `go.mod`.
- [ ] **Step 2: Write failing tests** `TestDurations_ParsesList` (`"10s,1m,10m"` → `[10s 1m 10m]`), `TestDurations_Default` (unset → default), `TestDurations_Invalid` (`"10s,banana"` → error naming the key), `TestRequired_Missing` (error contains the key name), `TestInt_Invalid`. Use `t.Setenv`.
- [ ] **Step 3:** Run `go test ./internal/config/...` → FAIL (undefined).
- [ ] **Step 4:** Implement with `os.LookupEnv`, `strconv`, `time.ParseDuration`.
- [ ] **Step 5:** Run `go test ./...` → PASS.
- [ ] **Step 6:** Commit `chore: scaffold module and env config helpers` (includes the spec status change).

**Done when:** `go test ./...` passes and `git log` shows one commit on `main`.

### Task 2: Migrations, Postgres in compose, test harness

**Files:**
- Create: `migrations/000001_init.up.sql`, `migrations/000001_init.down.sql`, `migrations/embed.go` (`package migrations; //go:embed *.sql; var FS embed.FS`), `internal/store/migrate.go`, `internal/testenv/postgres.go` (build tag `integration`), `internal/store/migrate_integration_test.go`, `docker-compose.yml` at the repo root (so a plain `docker compose up` works from the root; `deploy/` holds only the config files it mounts — a small deviation from the spec's *suggested* layout)

**Interfaces:**
- Produces: `store.Migrate(dsn string) error` (golang-migrate with `iofs` source over `migrations.FS`, `pgx/v5` driver; `ErrNoChange` is not an error); `testenv.Postgres(t *testing.T) (dsn string)` (starts a `postgres:16-alpine` testcontainer, runs `store.Migrate`, registers cleanup).

Schema (spec §7.2, plus constraints):
- `notifications`: `id uuid primary key`, `idempotency_key text not null unique`, `request_hash text not null`, `channel text not null check (channel in ('webhook','email'))`, `recipient text not null`, `payload jsonb not null`, `status text not null check (status in ('accepted','delivering','retrying','delivered','dead'))`, `attempt_count int not null default 0`, `created_at timestamptz not null default now()`, `updated_at timestamptz not null default now()`.
- `outbox`: `id bigserial primary key`, `notification_id uuid not null references notifications(id)`, `topic text not null`, `payload jsonb not null`, `headers jsonb not null default '{}'`, `created_at timestamptz not null default now()`, `published_at timestamptz null`; partial index `outbox_unpublished_idx on outbox (id) where published_at is null`.
- `delivery_attempts`: `id bigserial primary key`, `notification_id uuid not null references notifications(id)`, `attempt int not null`, `result text not null check (result in ('success','retryable_error','permanent_error'))`, `http_status int null`, `error text null`, `duration_ms int not null`, `created_at timestamptz not null default now()`; index on `(notification_id, attempt)`.

- [ ] **Step 1: Failing integration test** `TestMigrate_UpIsIdempotent`: `dsn := testenv.Postgres(t)`; calling `store.Migrate(dsn)` a second time returns `nil`; query `information_schema.tables` → contains `notifications`, `outbox`, `delivery_attempts`.
- [ ] **Step 2:** `go test -tags=integration ./internal/store/...` → FAIL.
- [ ] **Step 3:** Write the SQL, `embed.go`, `Migrate`, `testenv.Postgres`.
- [ ] **Step 4:** Re-run → PASS. Also `go test ./...` (unit, no tag) → PASS without Docker.
- [ ] **Step 5:** `docker-compose.yml` with `postgres` (healthcheck `pg_isready`, named volume) and `migrate` (`migrate/migrate`, mounts `./migrations`, `depends_on: postgres: service_healthy`, `command: -path /migrations -database $DSN up`).
- [ ] **Step 6:** Verify `docker compose up -d postgres migrate` then `docker compose ps -a` → `migrate` exited 0; `docker compose exec postgres psql -U notif -c '\dt'` lists the three tables. `docker compose down -v`.
- [ ] **Step 7:** Commit `feat(store): add schema migrations and postgres compose service`.

**Done when:** integration test passes and the migrate container exits 0 in compose.

### Task 3: Request validation and idempotency hash

**Files:**
- Create: `internal/api/request.go`, `internal/api/request_test.go`

**Interfaces:**
- Produces: `type CreateRequest struct { Channel string; Recipient string; Payload json.RawMessage }` (JSON tags `channel`, `recipient`, `payload`); `func ParseCreateRequest(body []byte) (CreateRequest, error)` (returns `*ValidationError{Field, Msg string}`); `func (r CreateRequest) Hash() (string, error)`; `func ValidateIdempotencyKey(k string) error` (1–255 chars, printable ASCII).

- [ ] **Step 1: Failing table test** `TestParseCreateRequest`:
  - valid webhook `{"channel":"webhook","recipient":"https://x.test/h","payload":{"a":1}}` → ok
  - valid email `{"channel":"email","recipient":"a@b.test","payload":{"subject":"s","body":"b"}}` → ok
  - errors (field named in `ValidationError.Field`): unknown channel `sms`; webhook recipient `ftp://x`, `not a url`, relative `/h`; email recipient `nope`; email payload missing `subject`; payload `[1]`, `"str"`, `null`, missing; unknown top-level field (`DisallowUnknownFields`); trailing garbage after the JSON object; body not JSON.
- [ ] **Step 2: Failing test** `TestHash_KeyOrderInsensitive`: `{"payload":{"a":1,"b":2},...}` and `{"payload":{"b":2,"a":1},...}` → equal hashes; different `recipient` → different hash.
- [ ] **Step 3: Failing test** `TestValidateIdempotencyKey`: `""` err, 256×`a` err, `"k\n"` err, `"order-123"` ok.
- [ ] **Step 4:** Run → FAIL. Implement (`net/url` with scheme `http|https` and non-empty host; `net/mail.ParseAddress`; hash = `sha256` hex over `json.Marshal(struct{Channel, Recipient string; Payload any})`).
- [ ] **Step 5:** `go test ./...` → PASS. Commit `feat(api): validate create requests and compute idempotency hash`.

**Done when:** all table cases pass.

### Task 4: Store — create notification + outbox row in one transaction

**Files:**
- Create: `internal/store/types.go`, `internal/store/notifications.go`, `internal/outbox/enqueue.go`, `internal/store/notifications_integration_test.go`

**Interfaces:**
- Produces:
  - `type Status string` consts `StatusAccepted, StatusDelivering, StatusRetrying, StatusDelivered, StatusDead`; `type Channel string` consts `ChannelWebhook, ChannelEmail`.
  - `type Notification struct { ID uuid.UUID; IdempotencyKey, RequestHash string; Channel Channel; Recipient string; Payload json.RawMessage; Status Status; AttemptCount int; CreatedAt, UpdatedAt time.Time }`
  - `type Attempt struct { Attempt int; Result string; HTTPStatus *int; Error *string; DurationMS int; CreatedAt time.Time }`
  - `type NewNotification struct { IdempotencyKey, RequestHash string; Channel Channel; Recipient string; Payload json.RawMessage; TraceHeaders map[string]string }`
  - `type Store struct{...}`; `func New(pool *pgxpool.Pool) *Store`
  - `func (s *Store) Create(ctx context.Context, in NewNotification) (n Notification, created bool, err error)`; `var ErrIdempotencyConflict`, `var ErrNotFound`
  - `func (s *Store) Get(ctx context.Context, id uuid.UUID) (Notification, []Attempt, error)`
  - `outbox.Entry{ NotificationID uuid.UUID; Topic string; Payload []byte; Headers map[string]string }`; `func outbox.Enqueue(ctx context.Context, tx pgx.Tx, e outbox.Entry) error`
  - `dispatch.Message{ NotificationID uuid.UUID \`json:"notification_id"\`; Attempt int \`json:"attempt"\` }` in `internal/dispatch/message.go`, with `Encode() []byte` / `Decode([]byte) (Message, error)`; `const dispatch.TopicDispatch = "notifications.dispatch"`.

`Create` algorithm (readable on purpose; keep these comments in code):
```
begin
  insert into notifications (...) values (...) on conflict (idempotency_key) do nothing returning *
  if a row came back:  outbox.Enqueue(tx, {topic: dispatch, payload: Message{id, attempt: 1}, headers: TraceHeaders}); commit; return n, true
  else: select * from notifications where idempotency_key = $1
        if request_hash differs → rollback, ErrIdempotencyConflict
        rollback; return existing, false
```
(A concurrent insert with the same key blocks on the unique index until the first transaction commits, then `DO NOTHING` falls through to the select.)

- [ ] **Step 1: Failing integration tests:**
  - `TestCreate_InsertsNotificationAndOutboxRow`: `created == true`, status `accepted`, `attempt_count 0`; exactly one outbox row with `topic='notifications.dispatch'`, `published_at IS NULL`, payload decodes to `{id, 1}`, headers equal `TraceHeaders`.
  - `TestCreate_SameKeySameHash_ReturnsOriginal`: second call → same ID, `created == false`; still 1 notification, 1 outbox row.
  - `TestCreate_SameKeyDifferentHash_Conflict`: `errors.Is(err, store.ErrIdempotencyConflict)`; row counts unchanged.
  - `TestCreate_ConcurrentSameKey` *(Review Focus 1)*: 20 goroutines start together (barrier channel) with the same key/hash → all return the same ID, exactly one `created == true`, `count(*)` 1 in both tables.
  - `TestGet_NotFound` → `ErrNotFound`; `TestGet_ReturnsAttemptsOrdered` (insert two attempt rows directly with SQL → returned ordered by attempt, id).
- [ ] **Step 2:** Run with `-tags=integration` → FAIL. Implement. Re-run → PASS.
- [ ] **Step 3:** Commit `feat(store): create notifications and outbox rows atomically with idempotency`.

**Done when:** all five tests pass, including the concurrent one run with `-count=5`.

### Task 5: HTTP API handlers

**Files:**
- Create: `internal/api/server.go`, `internal/api/handlers.go`, `internal/api/auth.go`, `internal/api/handlers_test.go`

**Interfaces:**
- Consumes: Task 3 parsing; Task 4 types and errors.
- Produces: `type NotificationStore interface { Create(ctx, store.NewNotification) (store.Notification, bool, error); Get(ctx, uuid.UUID) (store.Notification, []store.Attempt, error); Ping(ctx) error }` (add `Ping` to `store.Store`); `func NewServer(st NotificationStore, apiKey string, logger *slog.Logger) http.Handler`.

Routes (Go 1.22+ patterns): `POST /v1/notifications`, `GET /v1/notifications/{id}`, `GET /healthz` (always 200), `GET /readyz` (200 if `Ping` ok, else 503). `/v1/*` requires `Authorization: Bearer <API_KEY>` compared with `crypto/subtle.ConstantTimeCompare` → else `401`. Body capped with `http.MaxBytesReader` at 1 MiB → `413`. Errors are JSON `{"error": "<msg>", "field": "<field or omitted>"}`.

Responses: `202 {"id","status"}` new; `200 {"id","status"}` + `Idempotent-Replayed: true` replay; `422` conflict; `400` validation / missing or invalid key / non-UUID id; `404` unknown id. GET body: `{id, channel, recipient, status, attempt_count, created_at, updated_at, attempts:[{attempt, result, http_status, error, duration_ms, created_at}]}`.

- [ ] **Step 1: Failing `httptest` tests** with an in-memory fake store:
  - `TestCreate_Accepted202`, `TestCreate_Replay200WithHeader`, `TestCreate_Conflict422`, `TestCreate_MissingIdempotencyKey400`, `TestCreate_Unauthorized401` (no header, wrong key, `Basic` scheme), `TestGet_404`, `TestGet_BadUUID400`, `TestGet_ReturnsAttempts`, `TestReadyz_503WhenPingFails`, `TestHealthz_NoAuth`.
  - `TestCreate_RejectsBadBodies` *(Review Focus 5)*: `not json` → 400; payload `[1]` → 400; 2 MiB body → 413; for each, `fake.createCalls == 0`.
- [ ] **Step 2:** Run → FAIL. Implement. Run → PASS.
- [ ] **Step 3:** Commit `feat(api): add notification HTTP handlers with bearer auth`.

**Done when:** handler tests pass with `-race`.

### Task 6: `cmd/api`, Dockerfile, api in compose

**Files:**
- Create: `cmd/api/main.go`, `Dockerfile`, `.dockerignore`, `.env.example` (documents every env var; compose has inline dev defaults so no `.env` is required)
- Modify: `docker-compose.yml`, `README.md` (run + curl section)

Env: `DATABASE_URL` (required), `API_KEY` (required), `HTTP_ADDR` (`:8080`). Main: pgxpool, `slog` JSON to stdout, `http.Server` with `ReadHeaderTimeout 5s`, graceful shutdown on SIGINT/SIGTERM (`signal.NotifyContext`, 10s drain).

Dockerfile: `golang:1.27` builder → `CGO_ENABLED=0 go build -o /out/ ./cmd/...` → `gcr.io/distroless/static-debian12:nonroot` with all binaries in `/app/`.

- [ ] **Step 1:** Implement main, Dockerfile, compose `api` service (`depends_on: migrate: service_completed_successfully`, healthcheck: there is no shell in distroless, so the healthcheck is `["CMD", "/app/api", "-healthcheck"]`, a flag that GETs `/healthz` and exits 0/1).
- [ ] **Step 2: Verify manually** (record the output in the milestone report):
  - `docker compose up --build -d` → `docker compose ps` shows api healthy.
  - `curl.exe -i -X POST localhost:8080/v1/notifications -H "Authorization: Bearer dev-api-key" -H "Idempotency-Key: k1" -d '{"channel":"webhook","recipient":"http://fakereceiver:8090/hook","payload":{"hello":"world"}}'` → 202; repeat → 200 same id; change payload → 422.
  - `docker compose exec postgres psql -U notif -c "select id, topic, published_at from outbox"` → one row, `published_at` empty.
- [ ] **Step 3:** `go test ./...` and `go test -tags=integration ./...` → PASS. Commit `feat(api): wire api binary, Dockerfile and compose service`.

**Done when:** the curl sequence above behaves as stated from a clean `docker compose up`.

**🛑 M1 checkpoint:** stop and report (a) how to run/verify, (b) decisions, (c) 3–5 interview Q&As. Wait for go.

---

# M2 — Relay, worker, webhook happy path end to end, fakereceiver

### Task 7: Kafka foundation

**Files:**
- Create: `internal/kafka/client.go`, `internal/kafka/topics.go`, `internal/testenv/redpanda.go` (tag `integration`), `internal/kafka/topics_integration_test.go`
- Modify: `docker-compose.yml` (add `redpanda`, single node, dev mode, healthcheck `rpk cluster health`)

**Interfaces:**
- Produces: `type TopicSpec struct { Name string; Partitions int32 }`; `func kafka.EnsureTopics(ctx context.Context, cl *kgo.Client, specs []TopicSpec) error` (`kadm.CreateTopics`, treats `TOPIC_ALREADY_EXISTS` as success, replication factor 1); `func kafka.DefaultTopics(retryTiers int) []TopicSpec` (dispatch 12, `notifications.retry.<i>` 3 each for i=1..tiers, `notifications.dlq` 1); `func kafka.RetryTopic(tier int) string`; `const kafka.TopicDLQ = "notifications.dlq"`; `testenv.Redpanda(t) (brokers []string)`.

- [ ] **Step 1: Failing tests** `TestEnsureTopics_CreatesAndIsIdempotent` (integration: call twice, `kadm.ListTopics` contains all names with expected partition counts) and `TestDefaultTopics` (unit: 3 tiers → 5 specs, names exact).
- [ ] **Step 2:** FAIL → implement → PASS. Commit `feat(kafka): add topic definitions and idempotent topic creation`.

**Done when:** both tests pass.

### Task 8: Outbox relay

**Files:**
- Create: `internal/outbox/relay.go`, `internal/outbox/relay_integration_test.go` (real PG + fake publisher, and one real-Redpanda test), `internal/kafka/publisher.go`, `cmd/relay/main.go`
- Modify: `docker-compose.yml` (add `relay`)

**Interfaces:**
- Consumes: `outbox.Entry`, schema from Task 2.
- Produces: `type Record struct { Key, Value []byte; Topic string; Headers map[string]string }`; `type Publisher interface { Publish(ctx context.Context, recs []Record) error }` (all-or-error); `kafka.NewPublisher(cl *kgo.Client) outbox.Publisher` (uses `ProduceSync`, returns the first error); `type Relay struct`; `func NewRelay(pool *pgxpool.Pool, pub Publisher, batchSize int, logger *slog.Logger) *Relay`; `func (r *Relay) PublishBatch(ctx) (int, error)`; `func (r *Relay) Run(ctx context.Context, pollInterval time.Duration) error` (loops `PublishBatch`; sleeps `pollInterval` only when the batch was empty or errored); `func (r *Relay) Cleanup(ctx context.Context, retention time.Duration) (int64, error)` (deletes published rows older than retention).

`PublishBatch` (one transaction, comments kept in code):
```
begin
select id, notification_id, topic, payload, headers from outbox
  where published_at is null order by id limit $batch for update skip locked
publish all (key = notification_id) and wait for acks     -- on error: rollback, return error
update outbox set published_at = now() where id = any($ids)
commit                                                    -- crash before commit ⇒ batch republished (expected duplicate)
```

Env: `DATABASE_URL`, `KAFKA_BROKERS`, `RELAY_BATCH_SIZE` (500), `RELAY_POLL_INTERVAL` (100ms), `OUTBOX_RETENTION` (24h), `OUTBOX_CLEANUP_INTERVAL` (1m), `RETRY_DELAYS` (to size topic creation), `METRICS_ADDR` (`:9101`, used in M4).

- [ ] **Step 1: Failing integration tests** (PG testcontainer + recording fake publisher):
  - `TestPublishBatch_PublishesAndMarks`: 3 enqueued rows → fake got 3 records keyed by notification id in id order; all `published_at` set; second call returns 0.
  - `TestPublishBatch_PublisherError_LeavesRowsUnpublished` *(Review Focus 4)*: fake returns error → `published_at` still null; next call with healthy fake publishes them.
  - `TestPublishBatch_ConcurrentRelaysSkipLocked`: 200 rows, 4 relays calling `PublishBatch` concurrently until all return 0 → union of published keys = 200 distinct, sum of counts = 200 (no row claimed twice while locked).
  - `TestCleanup_DeletesOnlyOldPublished`.
  - Integration with real Redpanda, `TestRelay_PublishesToKafka`: one row → consume `notifications.dispatch` → value decodes to `dispatch.Message{id,1}`, headers carried over.
- [ ] **Step 2:** FAIL → implement → PASS.
- [ ] **Step 3:** Add `cmd/relay` + compose service; verify `docker compose up -d --build`, POST one notification, `published_at` becomes non-null within 1s, and `docker compose exec redpanda rpk topic consume notifications.dispatch -n 1` shows the message.
- [ ] **Step 4:** Commit `feat(relay): publish outbox rows to kafka after broker ack`.

**Done when:** all tests pass and the compose check shows the message on the topic.

### Task 9: Webhook signing and fakereceiver

**Files:**
- Create: `internal/delivery/webhook/signature.go`, `signature_test.go`, `internal/fakereceiver/server.go`, `server_test.go`, `cmd/fakereceiver/main.go`
- Modify: `docker-compose.yml` (add `fakereceiver`)

**Interfaces:**
- Produces: `func webhook.Sign(secret []byte, ts int64, body []byte) string` (returns `"sha256=<hex>"`); `func webhook.Verify(secret []byte, tsHeader, sigHeader string, body []byte, now time.Time, tolerance time.Duration) error` (`hmac.Equal`; errors `ErrBadSignature`, `ErrStaleTimestamp`); `func fakereceiver.New(cfg Config) *Server` (`http.Handler`); `type Config struct { Secret []byte; Latency time.Duration; Fail5xxRate, Fail4xxRate, TimeoutRate float64; Rand *rand.Rand }`.

fakereceiver behaviour:
- `POST /hook`: verify signature (bad → `401`); per-request query overrides for deterministic tests: `?mode=ok|500|400|timeout|fail_first&n=<k>` (`fail_first` returns 500 for the first k requests of a given `X-Notification-Id`, then 200); otherwise env-driven random rates; `timeout` sleeps 30s. Records every 2xx-acknowledged `X-Notification-Id`.
- `GET /stats` → `{"received": <2xx count>, "unique": <distinct ids>, "duplicates": <received-unique>}`; `POST /reset` clears.

- [ ] **Step 1: Failing tests:** `TestSign_KnownVector` (secret `"s3cret"`, ts `1700000000`, body `{"a":1}` → hex computed once with `openssl dgst -sha256 -hmac` and pasted as a literal); `TestVerify_RejectsTamperedBody`, `_WrongSecret`, `_StaleTimestamp` (6 min old with 5 min tolerance), `_MalformedHeader`; `TestFakeReceiver_CountsDuplicates` (same id twice → received 2, unique 1, duplicates 1), `TestFakeReceiver_FailFirst` (n=2 → 500, 500, 200), `TestFakeReceiver_RejectsUnsigned401`.
- [ ] **Step 2:** FAIL → implement → PASS. Commit `feat(webhook): add HMAC signing and fakereceiver`.

**Done when:** tests pass; `docker compose up` shows fakereceiver running.

### Task 10: Webhook sender with result classification

**Files:**
- Create: `internal/delivery/delivery.go`, `internal/delivery/webhook/sender.go`, `sender_test.go`

**Interfaces:**
- Produces:
  - `type Outcome int` consts `Success, Retryable, Permanent`; `func (o Outcome) ResultString() string` → `success|retryable_error|permanent_error`.
  - `type Result struct { Outcome Outcome; HTTPStatus int; Err error; Duration time.Duration }`
  - `type Deliverer interface { Deliver(ctx context.Context, n store.Notification) Result }`
  - `func webhook.NewSender(secret []byte, client *http.Client, now func() time.Time) *Sender` (client default: `Timeout: 5s`, `CheckRedirect` returns `http.ErrUseLastResponse`).
  - `func webhook.Classify(status int, err error) delivery.Outcome` (pure).

Request: `POST recipient`, body = payload bytes, headers `Content-Type: application/json`, `X-Notification-Id`, `X-Timestamp`, `X-Signature`. The response body is drained through `io.LimitReader(resp.Body, 64<<10)` and then closed.

Classification: 2xx → Success; 408, 429, 5xx → Retryable; 3xx and other 4xx → Permanent; timeout / connection refused / DNS errors → Retryable; context canceled by shutdown → Retryable.

- [ ] **Step 1: Failing tests:** `TestClassify` table (200, 204, 301, 400, 401, 404, 408, 422, 429, 500, 503, `context.DeadlineExceeded`, `*net.OpError`); `TestSender_SendsSignedRequest` (httptest server verifies with `webhook.Verify` and checks `X-Notification-Id`); `TestSender_HangingServer_TimesOutRetryable` *(Review Focus 2)* (client timeout set to 200ms in test; server blocks → `Retryable`, Duration < 1s); `TestSender_HugeBody_NotBuffered` *(Review Focus 2)* (server streams 50 MiB with 200 → `Success` returned quickly, server observes the client close before it finishes writing); `TestSender_ConnectionRefused_Retryable`.
- [ ] **Step 2:** FAIL → implement → PASS. Commit `feat(webhook): deliver signed webhooks and classify outcomes`.

**Done when:** tests pass with `-race`.

### Task 11: Worker processing core (happy path)

**Files:**
- Create: `internal/store/attempts.go`, `internal/store/attempts_integration_test.go`, `internal/dispatch/processor.go`, `internal/dispatch/processor_test.go`

**Interfaces:**
- Produces:
  - `func (s *Store) ClaimAttempt(ctx context.Context, id uuid.UUID, attempt int) (n Notification, ok bool, err error)`: one `UPDATE … SET status='delivering', attempt_count=$attempt, updated_at=now() WHERE id=$1 AND ((status IN ('accepted','retrying') AND attempt_count=$attempt-1) OR (status='delivering' AND attempt_count=$attempt)) RETURNING *`. `ok=false` means skip.
  - `type AttemptRecord struct { NotificationID uuid.UUID; Attempt int; Result string; HTTPStatus *int; Error *string; Duration time.Duration }`
  - `func (s *Store) CompleteAttempt(ctx context.Context, rec AttemptRecord, next Status) error`: one tx; inserts `delivery_attempts`; `UPDATE notifications SET status=$next, updated_at=now() WHERE id=$1 AND status='delivering' AND attempt_count=$attempt`.
  - `type Processor struct`; `func NewProcessor(st AttemptStore, deliverers map[store.Channel]delivery.Deliverer, router FailureRouter, logger *slog.Logger) *Processor`; `func (p *Processor) Handle(ctx context.Context, msg Message) error` (a returned error means "don't commit the offset, retry the record"). `AttemptStore` = interface of `ClaimAttempt` + `CompleteAttempt`. `FailureRouter` is defined here as an interface (implemented in Task 14); M2 passes a router that returns an error ("retries not implemented") so failures stay uncommitted and visible.

- [ ] **Step 1: Failing integration tests (store):** `TestClaimAttempt_FirstAttempt` (accepted/0 → ok, status delivering, count 1); `TestClaimAttempt_DuplicateAfterDelivered_Skips`; `TestClaimAttempt_StaleAttemptNumber_Skips` (count 2, claim 2 while `retrying` → skip); `TestClaimAttempt_ReclaimAfterCrash` (delivering/1, claim 1 → ok); `TestCompleteAttempt_WritesRowAndStatus`.
- [ ] **Step 2: Failing unit tests (processor, fakes):** `TestHandle_Success_MarksDelivered`; `TestHandle_ClaimSkipped_DoesNotDeliver` (deliverer call count 0, returns nil); `TestHandle_UnknownChannel_Error`.
- [ ] **Step 3:** FAIL → implement → PASS. Commit `feat(worker): claim attempts with compare-and-set and process deliveries`.

**Done when:** all tests pass.

### Task 12: Worker consumer, `cmd/worker`, end-to-end happy path

**Files:**
- Create: `internal/dispatch/consumer.go`, `cmd/worker/main.go`, `test/e2e/e2e_integration_test.go`, `test/e2e/harness.go` (tag `integration`)
- Modify: `docker-compose.yml` (add `worker`)

**Interfaces:**
- Produces: `func NewConsumer(cl *kgo.Client, handle func(context.Context, *kgo.Record) error, logger *slog.Logger) *Consumer`; `func (c *Consumer) Run(ctx context.Context) error`. Client options: `ConsumerGroup("notification-worker")`, `ConsumeTopics(...)`, `DisableAutoCommit()`, `OnPartitionsAssigned/Revoked/Lost`. Design: **one goroutine per assigned partition** (the franz-go "goroutine per partition" pattern). The poll loop hands each partition's records to that partition's goroutine. The goroutine handles records in order and, after each successful `handle`, calls `CommitRecords` for that record. If `handle` errors, the goroutine retries the same record with a short fixed backoff (1s, ctx-aware) and never skips it. On revoke, the goroutine is stopped and waited for before the revoke returns. `Consumer` also exposes a hook `BeforeHandle func(ctx, partitionCtl, *kgo.Record) error` that stays nil in M2 and is used for `not-before` waits in Task 15.
- `test/e2e/harness.go`: `func StartStack(t *testing.T, cfg StackConfig) *Stack` starts PG + Redpanda containers and runs the api handler (`httptest.Server`), relay, worker and fakereceiver in-process; `Stack.Post(key string, body any) (*http.Response, map[string]any)`, `Stack.WaitStatus(id string, want store.Status, timeout time.Duration)`, `Stack.Receiver() *fakereceiver.Server`.

Worker env: `DATABASE_URL`, `KAFKA_BROKERS`, `WEBHOOK_SECRET` (required), `RETRY_DELAYS`, `SMTP_ADDR` (M3), `METRICS_ADDR` (`:9102`).

- [ ] **Step 1: Failing e2e test** `TestE2E_WebhookHappyPath`: POST webhook to `fakereceiver/hook?mode=ok` → `WaitStatus(delivered, 15s)`; `GET` shows 1 attempt `success` http 200; receiver stats `received 1, unique 1`.
- [ ] **Step 2:** FAIL → implement consumer + main → PASS.
- [ ] **Step 3: Compose verify:** clean `docker compose up --build -d`; POST to `http://fakereceiver:8090/hook` → within a few seconds `GET /v1/notifications/{id}` returns `delivered`; `curl.exe localhost:8090/stats` → `received 1`. Restart the worker (`docker compose restart worker`), POST again → delivered (offsets resume).
- [ ] **Step 4:** Commit `feat(worker): consume dispatch topic and deliver webhooks end to end`.

**Done when:** the e2e test passes and the compose check passes.

**🛑 M2 checkpoint:** report + Q&As, wait for go.

---

# M3 — Retry tiers, DLQ, classification, consumer idempotency, email

### Task 13: Retry policy

**Files:**
- Create: `internal/retry/policy.go`, `policy_test.go`

**Interfaces:**
- Produces: `type Policy struct { Delays []time.Duration; Jitter float64; Rand func() float64 }`; `type Decision struct { Kind DecisionKind; Tier int; NotBefore time.Time }` with `DecisionKind` consts `Retry, DeadLetter`; `func (p Policy) Next(failedAttempt int, outcome delivery.Outcome, now time.Time) Decision`; `func (p Policy) MaxAttempts() int` (= `1 + len(Delays)`).

Rules: Permanent → DeadLetter. Retryable and `failedAttempt <= len(Delays)` → Retry with `Tier = failedAttempt` and `NotBefore = now + Delays[tier-1] * (1 + Jitter*(2*Rand()-1))`. Otherwise DeadLetter.

- [ ] **Step 1: Failing tests:** `TestNext_Permanent_DeadLetters`; `TestNext_TierProgression` (attempts 1,2,3 → tiers 1,2,3; attempt 4 → DeadLetter); `TestNext_JitterBounds` (Rand 0 → 8s, Rand 1 → 12s, Rand .5 → 10s for a 10s delay with Jitter 0.2); `TestMaxAttempts_DefaultIsFour`.
- [ ] **Step 2:** FAIL → implement → PASS. Commit `feat(retry): add tiered backoff policy with jitter`.

### Task 14: Failure routing and the idempotency guard under failure

**Files:**
- Create: `internal/dispatch/router.go`, `router_test.go`
- Modify: `internal/dispatch/processor.go`, `processor_test.go`, `internal/store/attempts_integration_test.go`

**Interfaces:**
- Produces: `type FailureRouter interface { Route(ctx context.Context, n store.Notification, attempt int, res delivery.Result) (store.Status, error) }`; `func NewKafkaRouter(pub outbox.Publisher, policy retry.Policy, now func() time.Time) FailureRouter`. Route publishes `Message{id, attempt+1}` to `kafka.RetryTopic(tier)` with header `not-before` (Unix ms) and returns `StatusRetrying`, or publishes `Message{id, attempt}` + headers `error`, `attempts` to the DLQ and returns `StatusDead`. Trace headers are forwarded (wired in M4).

Processor order (comment in code): `claim → deliver → (on failure) router.Route publishes and awaits ack → CompleteAttempt(next status) → return nil (offset committed)`.

- [ ] **Step 1: Failing unit tests** (fake publisher, fake store): `TestHandle_Retryable_PublishesNextTierThenMarksRetrying` (publish happens before `CompleteAttempt`, checked via call order log); `TestHandle_Permanent_GoesToDLQ`; `TestHandle_OutOfTiers_GoesToDLQ` (attempt 4); `TestHandle_RouterPublishFails_ReturnsErrorAndDoesNotComplete`.
- [ ] **Step 2: Failing integration tests** (real PG, fake publisher):
  - `TestDuplicateDispatchWhileRetrying_NoSecondChain`: attempt 1 fails → retrying; replay the attempt-1 message → deliverer not called, no new publish.
  - `TestCrashAfterClaim_RedeliveryCompletes` *(Review Focus 3)*: `ClaimAttempt(id,1)` then drop (simulated crash); `Handle(Message{id,1})` → delivers, status `delivered`, exactly one attempt row with attempt 1.
  - `TestCrashAfterRetryPublish_BeforeComplete`: router publishes, store `CompleteAttempt` injected to fail once → `Handle` returns error; second `Handle` re-delivers and publishes again; the later `Message{id,2}` duplicates resolve to a single claim (second claim of 2 skipped).
- [ ] **Step 3:** FAIL → implement → PASS. Commit `feat(worker): route failures to retry tiers and DLQ with ack-before-status ordering`.

**Done when:** all tests pass; the three crash/duplicate scenarios are named exactly as above (they're cited in ADR-0002).

### Task 15: Retry consumers with `not-before`

**Files:**
- Create: `internal/dispatch/delay.go`, `delay_test.go`
- Modify: `internal/dispatch/consumer.go`, `cmd/worker/main.go`, `test/e2e/e2e_integration_test.go`

**Interfaces:**
- Produces: `func WaitUntilDue(ctx context.Context, rec *kgo.Record, now func() time.Time, pause, resume func(), sleep func(context.Context, time.Duration) error) error`. It reads the `not-before` header; if that time is in the future it calls `pause()` (→ `PauseFetchPartitions` for this record's topic/partition), sleeps until due, then calls `resume()`. A missing header means proceed. A malformed header is logged and the record proceeds (it is not dropped).
- Worker runs **one consumer per topic** (dispatch + each retry tier). Each has its own group (`notification-worker-dispatch`, `notification-worker-retry-1`, …), so a long sleep on tier 3 never stalls dispatch.

- [ ] **Step 1: Failing unit tests:** `TestWaitUntilDue_FutureSleepsAndPauses` (fake clock: sleep called with 5s, pause before sleep, resume after); `TestWaitUntilDue_PastNoSleep`; `TestWaitUntilDue_NoHeader`; `TestWaitUntilDue_ContextCanceled_ReturnsErr_ResumeStillCalled`.
- [ ] **Step 2: Failing e2e tests** (harness with `RETRY_DELAYS=300ms,600ms,900ms`):
  - `TestE2E_RetryThenSuccess`: `?mode=fail_first&n=2` → delivered; attempts `[retryable_error, retryable_error, success]`; time between attempts 1→2 ≥ 240ms (300ms −20%).
  - `TestE2E_AlwaysFailing_EndsInDLQ`: `?mode=500` → `dead` after 4 attempts; one record on `notifications.dlq`.
  - `TestE2E_Permanent400_DeadAfterOne`: `?mode=400` → `dead`, 1 attempt.
  - `TestE2E_DuplicateDispatch_NoDoubleDelivery`: produce the same dispatch message 3× directly to Kafka → receiver `received 1`.
- [ ] **Step 3:** FAIL → implement → PASS. Commit `feat(worker): consume retry tiers honoring not-before`.

**Done when:** all e2e tests pass 3 runs in a row (`-count=3`).

### Task 16: Email channel

**Files:**
- Create: `internal/delivery/email/sender.go`, `sender_test.go`, `sender_integration_test.go`, `internal/testenv/mailpit.go`
- Modify: `cmd/worker/main.go` (register `ChannelEmail`), `docker-compose.yml` (add `mailpit`), `test/e2e/…` (email case)

**Interfaces:**
- Produces: `func email.NewSender(addr, from string, timeout time.Duration) *Sender` implements `delivery.Deliverer`; `func email.Classify(err error) delivery.Outcome` (`*textproto.Error` 5xx → Permanent, 4xx → Retryable; net/timeout errors → Retryable; nil → Success). Message: `From`, `To`, `Subject` from payload, `Message-ID: <{id}@notification-service>`, `X-Notification-Id`, plain-text body. Dialing uses `net.Dialer` with timeout + `smtp.NewClient` (not `smtp.SendMail`, which has no timeout). Header values are checked for CR/LF; a subject containing them → Permanent.

- [ ] **Step 1: Failing tests:** `TestClassify` table; `TestBuildMessage_RejectsHeaderInjection` (subject `"hi\r\nBcc: x@y"` → error); integration `TestSender_DeliversToMailpit` (Mailpit container; its API `GET /api/v1/messages` shows subject and `X-Notification-Id`); e2e `TestE2E_EmailHappyPath`.
- [ ] **Step 2:** FAIL → implement → PASS.
- [ ] **Step 3: Compose verify:** POST an email notification → `delivered`; message visible at `http://localhost:8025`.
- [ ] **Step 4:** Commit `feat(email): deliver notifications over SMTP`.

**🛑 M3 checkpoint:** report + Q&As, wait for go.

---

# M4 — OpenTelemetry, metrics, Grafana

### Task 17: Tracing and structured logs end to end

**Files:**
- Create: `internal/telemetry/tracing.go`, `internal/telemetry/carrier.go`, `internal/telemetry/logging.go`, `carrier_test.go`, `logging_test.go`, `test/e2e/trace_integration_test.go`
- Modify: `internal/api` (wrap with `otelhttp.NewHandler`; inject context into `NewNotification.TraceHeaders` via `propagation.TraceContext{}`), `internal/outbox/relay.go` (span `outbox.publish` per record, parent = stored context, headers copied to the Kafka record), `internal/dispatch/consumer.go` + `router.go` (extract from record headers; span `notification.deliver` with attributes `notification.id`, `attempt`, `channel`; inject into retry/DLQ records), `webhook/sender.go` (transport `otelhttp.NewTransport`), all `cmd/*/main.go`, `docker-compose.yml` (add `jaeger`; `OTEL_EXPORTER_OTLP_ENDPOINT=http://jaeger:4317`)

**Interfaces:**
- Produces: `func telemetry.SetupTracing(ctx context.Context, service string) (shutdown func(context.Context) error, err error)` (OTLP gRPC exporter when `OTEL_EXPORTER_OTLP_ENDPOINT` is set, otherwise a no-op provider; sets the global TextMap propagator to TraceContext+Baggage); `type telemetry.RecordCarrier struct{ *kgo.Record }` implementing `propagation.TextMapCarrier` (hand-written, ~20 lines); `type telemetry.MapCarrier map[string]string` (alias of `propagation.MapCarrier` is fine); `func telemetry.NewLogger(service string) *slog.Logger` (JSON handler wrapped by a handler that adds `trace_id` and `span_id` from ctx); log calls that concern a notification always include `notification_id`.

- [ ] **Step 1: Failing unit tests:** `TestRecordCarrier_RoundTrip` (inject into record, extract → same trace id; `Set` replaces an existing key rather than duplicating it); `TestLogger_AddsTraceID` (log with a ctx holding a span → JSON has `trace_id`).
- [ ] **Step 2: Failing e2e test** `TestE2E_SingleTraceAcrossServices`: in-memory `tracetest.SpanRecorder` installed globally; one notification with `fail_first&n=1` → all spans `HTTP POST /v1/notifications`, `outbox.publish`, `notification.deliver` (×2) and the outbound client spans share one trace id.
- [ ] **Step 3:** FAIL → implement → PASS.
- [ ] **Step 4: Compose verify:** POST one notification; Jaeger UI (`localhost:16686`) shows one trace spanning `api`, `relay`, `worker`. Screenshot saved to `docs/img/trace.png` for the README.
- [ ] **Step 5:** Commit `feat(telemetry): propagate traces from API through outbox and kafka to delivery`.

### Task 18: Prometheus metrics

**Files:**
- Create: `internal/telemetry/metrics.go`, `metrics_test.go`, `internal/kafka/lag.go`
- Modify: api (`GET /metrics` unauthenticated; HTTP duration middleware labelled by route **pattern**, not raw path), relay (outbox lag collector), worker (attempt/delivered/dead/e2e latency; consumer lag poller), `cmd/*/main.go` (relay/worker serve `/metrics` on `METRICS_ADDR`)

Metrics (names fixed here):
| Name | Type | Labels | Where |
|---|---|---|---|
| `notif_accepted_total` | counter | `channel` | api, on `created == true` only |
| `notif_http_request_duration_seconds` | histogram | `route, method, code` | api |
| `notif_delivery_attempts_total` | counter | `channel, result` | worker |
| `notif_delivered_total` / `notif_dead_total` | counter | `channel` | worker, on status transition |
| `notif_e2e_delivery_seconds` | histogram (buckets .05…600) | `channel` | worker: `now - created_at` at `delivered` |
| `notif_outbox_unpublished` / `notif_outbox_oldest_unpublished_seconds` | gauge | – | relay, `prometheus.Collector` querying on scrape |
| `notif_consumer_lag` | gauge | `group, topic, partition` | worker, polled every 15s via `kadm.Lag` |

- [ ] **Step 1: Failing tests:** `TestAcceptedCounter_NotIncrementedOnReplay` (handler test, `testutil.ToFloat64` delta); `TestRouteLabel_UsesPattern` (`GET /v1/notifications/<uuid>` → label `/v1/notifications/{id}`); integration `TestOutboxCollector_ReportsLag` (2 unpublished rows → gauge 2); processor test `TestAttemptMetrics_ByResult`.
- [ ] **Step 2:** FAIL → implement → PASS. `curl.exe localhost:8080/metrics`, `:9101/metrics`, `:9102/metrics` show the series.
- [ ] **Step 3:** Commit `feat(telemetry): expose prometheus metrics for api, relay and worker`.

### Task 19: Prometheus + Grafana provisioning

**Files:**
- Create: `deploy/prometheus/prometheus.yml` (scrape api, relay, worker every 5s), `deploy/grafana/provisioning/datasources/prometheus.yml`, `deploy/grafana/provisioning/dashboards/dashboards.yml`, `deploy/grafana/dashboards/notification-service.json`
- Modify: `docker-compose.yml` (prometheus, grafana with anonymous viewer access, dashboard as home)

Dashboard panels: accepted/s; attempts/s by result; delivered vs dead /s; e2e latency p50/p99 (`histogram_quantile`); API p50/p99 by route; outbox unpublished + oldest age; consumer lag by group.

- [ ] **Step 1:** Write configs and dashboard.
- [ ] **Step 2: Verify:** clean `docker compose up -d`; send 50 notifications (mix of `ok`, `fail_first&n=1`, `400`) with a small PowerShell loop given in the README; `curl.exe "localhost:9090/api/v1/targets"` → 3 targets `up`; every panel at `localhost:3000` shows data. Screenshot to `docs/img/dashboard.png`.
- [ ] **Step 3:** Commit `feat(observability): provision prometheus and grafana dashboard`.

**🛑 M4 checkpoint:** report + Q&As, wait for go.

---

# M5 — Proof: integration suite, chaos, load, docs, CI

### Task 20: Integration suite audit

**Files:**
- Modify: `test/e2e/*`, plus any package missing coverage

- [ ] **Step 1:** Check that the spec §7.7 list is covered by named tests: API→outbox→relay→worker→fakereceiver (`TestE2E_WebhookHappyPath`); retries reaching the DLQ (`TestE2E_AlwaysFailing_EndsInDLQ`); duplicate dispatch with no double delivery (`TestE2E_DuplicateDispatch_NoDoubleDelivery`). Add a missing one if any; add `TestE2E_RelayRestart_NoLoss` (stop the relay mid-stream of 100 notifications, start a new one → all 100 delivered).
- [ ] **Step 2:** Run `go test -race ./...` and `go test -race -tags=integration ./... -count=1`; record durations. Fix flakes (no `time.Sleep` assertions; poll with deadlines).
- [ ] **Step 3:** Commit `test: complete end-to-end integration coverage`.

### Task 21: Chaos test

**Files:**
- Create: `chaos/main.go`, `chaos/summary.go`, `chaos/summary_test.go`, `chaos/README.md`
- No compose changes: the failure mix comes from per-request `?mode=` query params, so `docker compose up` stays the only setup.

Program (`go run ./chaos -duration 3m -rate 50`):
1. `POST /reset` on fakereceiver; generate load at `-rate` req/s, unique idempotency keys, webhook to `?mode=ok` (90%) / `fail_first&n=1` (8%) / `400` (2%); remember every id that got a 202.
2. Fault schedule via `docker compose`: kill + start `worker` (t=20s), kill + start `relay` (t=50s), `restart postgres` (t=80s), `restart redpanda` (t=110s), kill worker again (t=140s). The API may return 5xx while Postgres is down; those requests are counted as "rejected" and are not part of the accepted set.
3. After the load stops, poll until every accepted id is `delivered` or `dead`, or a 5 min timeout.
4. Print and write `chaos/last-run.json`: accepted, delivered, dead, **lost (non-terminal after timeout)**, rejected during faults, fakereceiver duplicates, wall time, host hardware (`runtime.NumCPU`, OS, plus a `-hardware` flag string for the CPU model/RAM). Exit code 1 if lost > 0.

- [ ] **Step 1:** Unit-test the pure parts: `TestSummarize` (classification of final statuses → counts, lost detection) and `TestSchedule_Order`.
- [ ] **Step 2:** Implement; run it against compose; keep `chaos/last-run.json`.
- [ ] **Step 3:** If lost > 0: stop, debug with `superpowers:systematic-debugging`, fix, add a regression test, rerun. Do not tune the assertion.
- [ ] **Step 4:** Commit `test(chaos): add fault-injection run asserting no lost notifications`.

**Done when:** a full run reports `lost: 0`, and the output file is committed.

### Task 22: k6 load test

**Files:**
- Create: `loadtest/script.js`, `loadtest/report.sql`, `loadtest/README.md`, `loadtest/results/<date>.md`
- Modify: `docker-compose.yml` (service `k6`, image `grafana/k6`, `profiles: ["loadtest"]`, mounts `./loadtest`)

Script: constant-arrival-rate scenario (rate/duration via env, default 200 req/s for 2 min), unique keys, payload `{"run_id": __ENV.RUN_ID, …}`, `?mode=ok`; k6 thresholds are not used as pass/fail claims, only reporting. `report.sql`: for `payload->>'run_id' = :run`, count by status, and `percentile_cont(0.5/0.99)` of `extract(epoch from updated_at - created_at)` over delivered rows, plus `count / (max(updated_at) - min(created_at))` for delivered throughput.

- [ ] **Step 1:** Run: `docker compose --profile loadtest run --rm -e RUN_ID=r1 k6 run /loadtest/script.js`, then `docker compose exec -T postgres psql -U notif -v run=r1 -f /loadtest/report.sql` (mount `./loadtest` into postgres read-only).
- [ ] **Step 2:** Raise the rate until either API p99 > 500ms or delivery falls behind (consumer lag keeps growing); record the highest sustained rate and the step where it broke.
- [ ] **Step 3:** Write `loadtest/results/2026-12-xx.md` with the exact commands, k6 summary (API p50/p99, req/s, errors), SQL output (e2e p50/p99, delivered throughput), worker/relay instance counts, and hardware (CPU model, cores, RAM, Docker Desktop resource limits, OS).
- [ ] **Step 4:** Commit `test(load): add k6 load test and recorded results`.

### Task 23: ADRs

**Files:**
- Create: `docs/adr/0001-outbox-and-kafka-vs-postgres-queue.md`, `docs/adr/0002-at-least-once-and-idempotency.md`, `docs/adr/0003-retry-topics-vs-in-process-retries.md`

Each: Context, Decision, Alternatives (from spec §6), Consequences, and "Evidence" linking test names (e.g. 0002 cites the Task 14 crash tests, `TestCreate_ConcurrentSameKey` and chaos duplicates).

- [ ] **Step 1:** Write them; every behavioral claim must link to a test or a recorded run. Commit `docs: add ADRs 0001-0003`.

### Task 24: README

**Files:**
- Modify: `README.md`

Sections (spec §7.9): problem; Mermaid architecture diagram; guarantees (at-least-once, no lost accepted notification as shown by chaos run X, stable `X-Notification-Id` for dedupe, HMAC signing) and **what's not guaranteed** (exactly-once to receivers and why; ordering across retries; SSRF protection for webhook URLs; per-tenant auth or limits; relay duplicates after a crash); how to run (`docker compose up`, curl examples, UIs and ports); verifying the webhook signature (snippet); measured numbers copied from `loadtest/results/*.md` and `chaos/last-run.json`, with hardware; trade-offs; v2 roadmap (spec §10); testing commands.

- [ ] **Step 1:** Write it. Then check every number and guarantee against its source file and list them in the commit body.
- [ ] **Step 2:** Follow the README from a fresh clone in a temp dir (`git clone . $env:TEMP\ns-check`; `docker compose up`), check the curl examples work, then `docker compose down -v`.
- [ ] **Step 3:** Commit `docs: write README with measured results`.

### Task 25: CI

**Files:**
- Create: `.github/workflows/ci.yml`, `.golangci.yml`

Jobs on `push`/`pull_request`: `lint` (golangci-lint action; linters: default + `errorlint`, `gosec`, `bodyclose`, `noctx`, `sqlclosecheck`, `contextcheck`); `unit` (`go test -race ./...`); `integration` (ubuntu-latest has Docker; `go test -race -tags=integration ./...`); `docker` (`docker compose build`).

- [ ] **Step 1:** Run lint locally: `docker run --rm -v ${PWD}:/app -w /app golangci/golangci-lint:latest golangci-lint run ./...` → fix findings until clean.
- [ ] **Step 2:** Validate workflow syntax with `docker run --rm -v ${PWD}:/repo rhysd/actionlint:latest -color` (in /repo).
- [ ] **Step 3:** Commit `ci: add lint, unit and integration workflow`. The README states CI is configured. It does **not** show a passing badge until the workflow has actually run on GitHub (after you create the remote).

**🛑 M5 checkpoint:** final report + Q&As.
