# notifyctl CLI and API reference Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A Go CLI, `notifyctl`, to send notifications, follow them, run small bursts and read metrics against the running stack, plus `docs/api.md` documenting every endpoint.

**Architecture:** Logic lives in `internal/cli` (HTTP clients for the API, the fake receiver and Prometheus; follow/burst loops; output). `cmd/notifyctl` only parses flags, wires config from flags/env and maps results to exit codes. The existing Dockerfile builds it into the image; a `tools`-profile compose service runs it.

**Tech Stack:** Go 1.27, stdlib `flag`/`net/http`/`encoding/json`, `github.com/google/uuid` (already a dependency). No new dependencies.

**Spec:** `docs/superpowers/specs/2026-12-10-notifyctl-cli-design.md`

**Order agreed with the owner:** Phase 1 (Tasks 1–5) builds the CLI and the docs and is verified by hand against `docker compose up`. Phase 2 (Tasks 6–8) adds unit and integration tests; start it only after the owner has seen Phase 1. That is why Phase 1 steps verify by running commands rather than test-first.

## Global Constraints

- No new module dependencies. Flags with stdlib `flag`, one `FlagSet` per subcommand.
- Lint (`.golangci.yml`) applies to `internal/cli` and `cmd/notifyctl`: every request built with `http.NewRequestWithContext` (noctx), every response body closed (bodyclose), errors compared with `errors.Is/As` (errorlint), `gofmt`.
- The CLI never validates request content itself: it sends what it was given and shows the API's answer (anti-goal in the spec). It only rejects flag combinations it cannot turn into a request.
- Defaults: `--api` `http://localhost:8080`, `--api-key` `dev-api-key`, `--receiver` `http://localhost:8090`, `--prometheus` `http://localhost:9090`, `--receiver-url-for-worker` `http://fakereceiver:8090`. Env: `NOTIFYCTL_API`, `NOTIFYCTL_API_KEY`, `NOTIFYCTL_RECEIVER`, `NOTIFYCTL_PROMETHEUS`; `NO_COLOR` disables colour. Flag beats env beats default.
- Exit codes: 0 success / ended `delivered`; 1 rejected (4xx/5xx) or ended `dead`; 2 usage error; 3 a service unreachable or `--timeout` hit.
- Terminal statuses: `delivered`, `dead`. Others: `accepted`, `delivering`, `retrying`.
- `follow` and `burst` default `--timeout` 15m; `follow --interval` default 1s; `burst --concurrency` default 20.
- With `--json`, stdout carries only JSON; human messages and errors go to stderr.
- Repo docs and code comments are in English.

## Review Focus

1. **API not running / wrong port:** a clear one-line error naming the URL it tried, exit 3, no Go stack or raw `dial tcp` dump only. Test in Task 7.
2. **Ctrl+C during `follow` or `burst`:** stops promptly, prints the state so far (burst summary), exit 3. Test in Task 6 (`Burst` and `Follow` return on cancelled context with partial result).
3. **Wrong API key (401):** prints the API's error message, exit 1, not a JSON decode error. Test in Task 6.
4. **Bad flag combinations:** `--mode` with `--to`, unknown `--mode`, `--channel email` without `--to`, `--n` < 1, unknown subcommand → usage message on stderr, exit 2. Test in Task 7.
5. **Fresh stack with no traffic:** Prometheus returns empty vectors and the quantile is NaN → `metrics` shows 0 and `—`, never `NaN` or a crash. Test in Task 6.

---

## Phase 1 — build and verify by hand

### Task 1: Client, `send`, `status`, `health`, compose service

**Files:**
- Create: `internal/cli/client.go`, `internal/cli/recipient.go`, `internal/cli/output.go`, `internal/cli/exit.go`
- Create: `cmd/notifyctl/main.go`
- Modify: `docker-compose.yml` (new `notifyctl` service after `fakereceiver`)

**Interfaces:**
- Produces (`internal/cli`):
  - `type Client struct { API, APIKey, Receiver, Prometheus string; HTTP *http.Client }`
  - `type UnreachableError struct { URL string; Err error }` with `Error() string` = `"cannot reach <URL>: <Err>"` and `Unwrap()`. Every transport failure from any `Client` method is wrapped in it.
  - `type SendRequest struct { Channel string `json:"channel"`; Recipient string `json:"recipient"`; Payload json.RawMessage `json:"payload"` }`
  - `type SendResult struct { HTTPStatus int; Replayed bool; Key string; ID string; Status string; Error string; Field string }` — non-2xx is a result, not a Go error.
  - `func (c *Client) Send(ctx context.Context, key string, r SendRequest) (SendResult, error)`
  - `type Attempt struct { Attempt int; Result string; HTTPStatus *int; Error *string; DurationMS int; CreatedAt time.Time }` (JSON tags as in `internal/api/handlers.go`: `attempt, result, http_status, error, duration_ms, created_at`)
  - `type Notification struct { ID, Channel, Recipient, Status string; AttemptCount int; CreatedAt, UpdatedAt time.Time; Attempts []Attempt }` (tags `id, channel, recipient, status, attempt_count, created_at, updated_at, attempts`)
  - `type APIError struct { HTTPStatus int; Message, Field string }` implementing `error` — returned by `Get` for non-200.
  - `func (c *Client) Get(ctx context.Context, id string) (Notification, error)`
  - `type Health struct { Healthz, Readyz int }` (HTTP status codes); `func (c *Client) Health(ctx context.Context) (Health, error)`
  - `func IsTerminal(status string) bool`
  - `func ModeURL(base, mode string, n int) (string, error)` — modes `ok, fail_first, 400, 500, timeout`; `fail_first` adds `&n=<n>`; result `<base>/hook?mode=<mode>`. Unknown mode → error listing valid ones.
  - `func NewKey(prefix string) string` → `prefix + "-" + uuid.NewString()`
  - `type Printer struct { Out, Err io.Writer; Color, JSON bool }` with `Send(SendResult)`, `Notification(Notification)`, `Health(Health)`, `Errorf(format string, args ...any)`
  - Exit constants: `ExitOK = 0`, `ExitFailed = 1`, `ExitUsage = 2`, `ExitUnreachable = 3`; `func ExitFor(err error) int` (UnreachableError or `context.DeadlineExceeded`/`Canceled` → 3, APIError → 1, nil → 0).
- Produces (`cmd/notifyctl`): `func run(ctx context.Context, args []string, stdout, stderr io.Writer, env func(string) string) int`; `main` calls it with `signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)`, `os.Getenv`, and `os.Exit`.

- [ ] **Step 1: Implement `internal/cli` client, recipient, exit and output pieces above.**
  `Client.HTTP` defaults to a client with a 10 s timeout when nil. `Send` sets `Authorization: Bearer <APIKey>`, `Idempotency-Key`, `Content-Type: application/json`; reads `Idempotent-Replayed: true`; decodes `{id,status}` on 2xx and `{error,field}` otherwise. Human output of `Send`: `HTTP <code>  [replayed]  key <key>  id <id>  status <status>`, or `HTTP <code>  <field>: <error>`. `Notification` prints a header line (id, channel, recipient, coloured status) then one line per attempt: `#<n> <result> <http_status or -> <duration>ms <time> <error>`. ANSI colours only when `Color`: green `delivered`, yellow in-flight statuses, red `dead` and errors.
- [ ] **Step 2: Implement `cmd/notifyctl/main.go`** with global flags (`--api`, `--api-key`, `--receiver`, `--prometheus`, `--receiver-url-for-worker`, `--json`, `--no-color`) parsed before the subcommand, and subcommands `send`, `status <id>`, `health`, plus `help`. `send` flags: `--channel` (`webhook`), `--mode`, `--n` (1), `--to`, `--payload`, `--subject` (`Hello from notifyctl`), `--body` (`Sent by notifyctl.`), `--key`, `--follow` (wired in Task 2). Default webhook payload: `{"sent_by":"notifyctl","at":"<RFC3339 now>"}`. If neither `--mode` nor `--to` and channel is webhook, use mode `ok`. Colour on when stdout is a char device and neither `--no-color` nor `NO_COLOR`. `send` exits 1 when `HTTPStatus >= 400`.
- [ ] **Step 3: Add the compose service:**
  ```yaml
  # CLI for trying the stack by hand (see docs/api.md):
  #   docker compose run --rm notifyctl send --mode fail_first --follow
  notifyctl:
    image: notification-service:dev
    profiles: ["tools"]
    entrypoint: ["/app/notifyctl"]
    environment:
      NOTIFYCTL_API: http://api:8080
      NOTIFYCTL_RECEIVER: http://fakereceiver:8090
      NOTIFYCTL_PROMETHEUS: http://prometheus:9090
    depends_on:
      api:
        condition: service_healthy
  ```
- [ ] **Step 4: Build and lint.**
  Run: `go build ./... && go vet ./... && golangci-lint run ./internal/cli/... ./cmd/notifyctl/...`
  Expected: no output, exit 0.
- [ ] **Step 5: Verify by hand** with `docker compose up --build -d`, then each of:
  - `go run ./cmd/notifyctl health` → both 200, exit 0.
  - `go run ./cmd/notifyctl send --mode ok` → `HTTP 202 … status accepted`, exit 0; then `status <id>` → `delivered`, one attempt `ok 200`.
  - repeat `send --mode ok --key <same key>` with the same payload via `--payload` → `HTTP 200 replayed`; different `--payload` → `HTTP 422 Idempotency-Key: …`, exit 1.
  - `send --channel email --to user@example.com` → 202; the message appears in Mailpit (http://localhost:8025).
  - `send --to not-a-url` → `HTTP 400 recipient: …`, exit 1.
  - `--api http://localhost:9999 health` → `cannot reach http://localhost:9999/healthz: …`, exit 3.
  - `--api-key wrong status <id>` → shows the API's 401 message, exit 1.
  - `docker compose run --rm notifyctl send --mode ok` works from inside the network.
  Record the outputs in the task report.
- [ ] **Step 6: Commit**
  ```bash
  git add internal/cli cmd/notifyctl docker-compose.yml docs/superpowers/specs/2026-12-10-notifyctl-cli-design.md docs/superpowers/plans/2026-12-10-notifyctl-cli.md
  git commit -m "feat(cli): add notifyctl with send, status and health"
  ```

### Task 2: `follow` and `send --follow`

**Files:**
- Create: `internal/cli/follow.go`
- Modify: `internal/cli/output.go`, `cmd/notifyctl/main.go`

**Interfaces:**
- Consumes: `Client.Get`, `IsTerminal`, `Printer`, `ExitFor` from Task 1.
- Produces: `func Follow(ctx context.Context, c *Client, id string, interval time.Duration, onChange func(Notification)) (Notification, error)` — polls `Get`, calls `onChange` when `Status` or `AttemptCount` differs from the last seen (and once for the first read), returns the terminal notification, or the last seen one plus `ctx.Err()`. Transient `UnreachableError` during polling is retried until ctx ends (the chaos run restarts services); `APIError` stops it. `Printer.FollowLine(Notification)`: `HH:MM:SS  <status>  [#<n> <result> <http_status> <ms>ms]` for the latest attempt.

- [ ] **Step 1: Implement `Follow`, `Printer.FollowLine`, the `follow <id>` subcommand (`--interval` 1s, `--timeout` 15m) and `send --follow`.** After the loop, print the full `Notification` view. Exit: `delivered` → 0, `dead` → 1, timeout/interrupt → 3 (message `gave up after <timeout>; last status <status>`). With `--json`, print only the final notification JSON.
- [ ] **Step 2: Build and lint** (same command as Task 1 Step 4). Expected: exit 0.
- [ ] **Step 3: Verify by hand:**
  - `send --mode fail_first --follow` → lines through `retrying` to `delivered` in roughly 10–15 s, attempts `#1 failed 500`, `#2 ok 200`, exit 0.
  - `send --mode 400 --follow` → `dead` after one attempt, exit 1.
  - `send --mode 500 --follow --timeout 30s` → gives up after 30 s with last status `retrying`, exit 3.
  - Ctrl+C during a `follow` → stops at once, exit 3.
- [ ] **Step 4: Commit** — `git commit -m "feat(cli): follow a notification until delivered or dead"`

### Task 3: `burst`

**Files:**
- Create: `internal/cli/burst.go`
- Modify: `internal/cli/output.go`, `cmd/notifyctl/main.go`

**Interfaces:**
- Consumes: `Client.Send`, `Client.Get`, `IsTerminal`, `NewKey`, `ModeURL`.
- Produces:
  - `type BurstResult struct { Sent, Accepted, Rejected, Delivered, Dead, InFlight int; IDs []string }` (JSON tags snake_case).
  - `func Burst(ctx context.Context, c *Client, n, concurrency int, recipient string, interval time.Duration, progress func(BurstResult)) (BurstResult, error)` — sends n webhooks with keys `NewKey("notifyctl-burst")` and payload `{"n":<i>}` using `concurrency` workers, then polls the accepted ids (same concurrency) every `interval` until none is in flight or ctx ends; returns the partial result with `ctx.Err()` then. A send that fails at transport level counts as rejected.
  - `func ExpectDead(mode string, n int) bool` — true for `400`, `500`, `timeout`, and `fail_first` with n ≥ 4.
  - `func BurstOK(r BurstResult, expectDead bool) bool` — `InFlight == 0 && Rejected == 0` and (`Dead == 0` if not expectDead, else `Delivered == 0`).
  - `Printer.BurstProgress(BurstResult)` one line `HH:MM:SS  delivered x/y  dead d  in flight f`; `Printer.BurstSummary(BurstResult, ok bool)`.
- [ ] **Step 1: Implement the above and the `burst <n>` subcommand** (`--mode` default `ok`, `--n` 1, `--concurrency` 20, `--interval` 1s, `--timeout` 15m). Exit 0 if `BurstOK`, 3 on timeout/interrupt, else 1. Summary names "not terminal at timeout" as in-flight, not "lost".
- [ ] **Step 2: Build and lint.** Expected: exit 0.
- [ ] **Step 3: Verify by hand:** `receiver reset` is not there yet, so check counts via the summary: `burst 200` → all 200 delivered, exit 0; `burst 20 --mode 400` → 20 dead, exit 0; `burst 20 --mode fail_first --n 4 --timeout 30s` → exit 3 with in-flight retries; Ctrl+C mid-burst prints the partial summary.
- [ ] **Step 4: Commit** — `git commit -m "feat(cli): burst N notifications and wait for them"`

### Task 4: `metrics` and `receiver stats|reset`

**Files:**
- Create: `internal/cli/metrics.go`, `internal/cli/receiver.go`
- Modify: `internal/cli/output.go`, `cmd/notifyctl/main.go`

**Interfaces:**
- Consumes: `Client`, `UnreachableError`, `Printer`.
- Produces:
  - `type Metrics struct { QueriedAt time.Time; Accepted, Delivered, Dead map[string]float64 /* by channel */; Attempts map[string]float64 /* by result */; ConsumerLag float64; E2EP50, E2EP99 float64 /* seconds, NaN if no data */ }`
  - `func (c *Client) Metrics(ctx context.Context) (Metrics, error)` — `GET <Prometheus>/api/v1/query?query=<urlencoded>` for:
    - `sum by (channel) (notif_accepted_total)`, same for `notif_delivered_total`, `notif_dead_total`
    - `sum by (result) (notif_delivery_attempts_total)`
    - `sum(notif_consumer_lag)`
    - `histogram_quantile(0.5, sum by (le) (rate(notif_e2e_delivery_seconds_bucket[5m])))` and `0.99`
    Values arrive as strings in `value[1]`; parse with `strconv.ParseFloat` (accepts `NaN`). Empty vector → zero value (NaN for the quantiles). Non-`success` status → error with Prometheus's `error` field.
  - `func (c *Client) ReceiverStats(ctx context.Context) (fakereceiver.Stats, error)` (import `notification-service/internal/fakereceiver`), `func (c *Client) ReceiverReset(ctx context.Context) error` (expects 204).
  - `Printer.Metrics(Metrics)`: a small table, NaN shown as `—`, a footer `totals since the services started · queried HH:MM:SS · Prometheus scrapes every 5s`. `Printer.ReceiverStats(fakereceiver.Stats)`.
- [ ] **Step 1: Implement the above and subcommands `metrics`, `receiver stats`, `receiver reset`.**
- [ ] **Step 2: Build and lint.** Expected: exit 0.
- [ ] **Step 3: Verify by hand:** on a fresh `docker compose up` `metrics` shows zeros and `—`; after `burst 100` and ~5 s, accepted/delivered grow by 100 and p50/p99 show values; `receiver reset` then `receiver stats` → all 0; after `burst 10`, `received 10, unique 10, duplicates 0`; with Prometheus stopped (`docker compose stop prometheus`), `metrics` → `cannot reach …`, exit 3.
- [ ] **Step 4: Commit** — `git commit -m "feat(cli): show metrics from Prometheus and fake receiver stats"`

### Task 5: `docs/api.md` and README

**Files:**
- Create: `docs/api.md`
- Modify: `README.md` ("Run it": link to `docs/api.md` and a short "Try it with notifyctl" block; "Layout": add `cmd/notifyctl` and `internal/cli`; binaries table: add `cmd/notifyctl`)

- [ ] **Step 1: Write `docs/api.md`** with exactly the sections listed in the spec under "`docs/api.md`", taking every value from the code, not memory: routes and auth from `internal/api/server.go` and `auth.go`; body rules, key rules and 1 MiB limit from `request.go` and `handlers.go`; response shapes from `handlers.go`; statuses from `internal/store/types.go`; metrics and their labels from `internal/telemetry/metrics.go`; receiver modes from `internal/fakereceiver/server.go`. Each example request/response is one you ran against the stack. The `notifyctl` section lists configuration (flags, env, defaults), each command with one example, and the exit-code table.
- [ ] **Step 2: Check every example.** Run each `curl` and `notifyctl` example in the doc against `docker compose up`; the shown status codes and fields must match.
- [ ] **Step 3: Commit** — `git commit -m "docs: add an API reference and notifyctl usage"`

**Stop here and show the owner Phase 1 before starting Phase 2.**

---

## Phase 2 — tests (after the owner's go-ahead)

### Task 6: Unit tests for `internal/cli`

**Files:**
- Create: `internal/cli/client_test.go`, `internal/cli/follow_test.go`, `internal/cli/burst_test.go`, `internal/cli/metrics_test.go`, `internal/cli/recipient_test.go`

All against `httptest.Server` fakes; no Docker.

- [ ] **Step 1: Write tests:**
  - `TestModeURL`: `("http://r:8090","fail_first",2)` → `http://r:8090/hook?mode=fail_first&n=2`; `"ok"` → `…/hook?mode=ok`; `"nope"` → error.
  - `TestExpectDead`: true for `400`,`500`,`timeout`,`fail_first` n=4; false for `ok`, `fail_first` n=3.
  - `TestSend_SetsHeadersAndParsesReplay`: server asserts `Authorization: Bearer k`, `Idempotency-Key`, body; returns 200 + `Idempotent-Replayed: true` → `Replayed` true, `ID` set.
  - `TestSend_ErrorBody`: server returns 422 `{"error":"x","field":"Idempotency-Key"}` → `HTTPStatus` 422, `Error` "x", `Field` set, Go error nil.
  - `TestGet_Unauthorized` (Review Focus 3): 401 `{"error":"missing or invalid API key"}` → `*APIError` with that message; `ExitFor` → 1.
  - `TestClient_Unreachable`: closed server URL → `errors.As(err, &UnreachableError{})` and message contains the URL; `ExitFor` → 3.
  - `TestFollow_StopsAtTerminalAndReportsChanges`: server returns accepted, retrying, retrying, delivered → `onChange` called 3 times, result `delivered`.
  - `TestFollow_ContextCancelled` (Review Focus 2): never terminal, ctx timeout 50ms → returns last notification and `context.DeadlineExceeded`.
  - `TestBurst_CountsAndPartialOnCancel` (Review Focus 2): fake API accepting 10 and reporting 6 delivered, 4 retrying forever; ctx timeout → `Accepted 10, Delivered 6, InFlight 4`, error is ctx error.
  - `TestBurstOK`: table over the four rules.
  - `TestMetrics_EmptyAndNaN` (Review Focus 5): fake Prometheus returns `{"status":"success","data":{"resultType":"vector","result":[]}}` and `NaN` for quantiles → zeros, `math.IsNaN(E2EP50)`; and `Printer.Metrics` output contains `—` and not `NaN`.
  - `TestMetrics_ParsesVectors`: by-channel and by-result maps filled from labelled results.
- [ ] **Step 2: Run** `go test ./internal/cli/...` — Expected: PASS. If one fails, fix the code, not the expectation, unless the expectation contradicts the spec.
- [ ] **Step 3: Commit** — `git commit -m "test(cli): unit tests for the clients, follow, burst and metrics"`

### Task 7: Unit tests for `cmd/notifyctl`

**Files:**
- Create: `cmd/notifyctl/main_test.go`

- [ ] **Step 1: Write tests calling `run(ctx, args, &out, &errOut, env)`:**
  - `TestRun_UsageErrors` (Review Focus 4), each → 2 and a message on stderr: `send --mode ok --to http://x`, `send --mode nope`, `send --channel email`, `send --mode fail_first --n 0`, `frobnicate`, `status` (no id).
  - `TestRun_EnvAndFlagPrecedence`: env `NOTIFYCTL_API` points at server A, `--api` at server B → request hits B; only env → A.
  - `TestRun_Unreachable` (Review Focus 1): `--api` closed URL `health` → 3, stderr one line containing `cannot reach` and the URL.
  - `TestRun_JSONOnlyOnStdout`: `--json status <id>` against a fake API → stdout parses as JSON, nothing else on it.
  - `TestRun_SendExitCodes`: fake API 202 → 0; 400 → 1.
- [ ] **Step 2: Run** `go test ./cmd/notifyctl/...` — Expected: PASS.
- [ ] **Step 3: Commit** — `git commit -m "test(cli): flag parsing, precedence and exit codes"`

### Task 8: Integration tests against the real pipeline

**Files:**
- Create: `test/e2e/cli_integration_test.go` (`//go:build integration`, package `e2e`)

Uses `StartStack` from `test/e2e/harness.go` (`APIURL`, `ReceiverURL`, retry delays 300/600/900 ms) and `cli.Client{API: s.APIURL, APIKey: apiKey, Receiver: s.ReceiverURL}`; the worker reaches the receiver at `s.ReceiverURL`, so pass that to `ModeURL`.

- [ ] **Step 1: Write tests:**
  - `TestCLI_SendFollowDelivered`: `Send` mode `ok` then `Follow` → `delivered` within 30 s.
  - `TestCLI_FailFirstRetriesThenDelivers`: mode `fail_first`, n=1 → `delivered`, 2 attempts, first `http_status` 500.
  - `TestCLI_Permanent400IsDead`: mode `400` → `dead`, 1 attempt.
  - `TestCLI_IdempotentReplayAnd422`: same key and body → second `HTTPStatus` 200, `Replayed`; different body → 422, `Field` `Idempotency-Key`.
  - `TestCLI_BurstAllDelivered`: `Burst` 50, concurrency 10 → `Delivered 50`, `BurstOK` true; `ReceiverStats` → `Unique 50`.
- [ ] **Step 2: Run** `go test -tags=integration -p 2 ./test/e2e/ -run TestCLI -v` — Expected: PASS.
- [ ] **Step 3: Update the README "Tests" table** row "End to end" to mention the CLI tests, and run `golangci-lint run ./...` — Expected: exit 0.
- [ ] **Step 4: Commit** — `git commit -m "test(e2e): drive the pipeline through the notifyctl client"`
