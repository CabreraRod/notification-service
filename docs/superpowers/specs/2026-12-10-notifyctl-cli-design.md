# notifyctl: a CLI to exercise the service, and an API reference

Date: 2026-12-10

## Why

Today, trying the service by hand means copying `curl` commands from the README,
and the nicer helpers in `docs/demo/helpers.sh` only run inside the demo
container (bash + `jq`). The owner wants one tool to:

- **test** the running stack (send notifications, check where they end up),
- **show** it to others (readable output, following a notification live),
- **send** a few notifications of each kind on demand,
- **check the metrics** without opening Grafana.

Alongside it, a written reference for the HTTP API, which today exists only as
README examples and the handler code.

## Goals

- A Go binary, `cmd/notifyctl`, that talks to a running `docker compose up` stack.
- Usable without a local Go toolchain, through `docker compose run`, so the
  README's "Docker is all you need" promise keeps holding.
- Readable, coloured output by default; `--json` and meaningful exit codes for scripts.
- `docs/api.md`: every endpoint, header, status code and error, with examples,
  plus a section on the CLI.

## Non-goals

- Replacing the chaos run (`chaos/`) or the k6 load test. `burst` sends tens to
  a few hundred notifications, not sustained load.
- Admin operations the API doesn't have (DLQ replay, cancelling). The CLI only
  wraps what exists.
- An OpenAPI spec. Possible later; markdown is enough for now.
- Talking to Postgres or Kafka directly. The CLI sees only the API, the fake
  receiver and Prometheus, like any client.

## Anti-goals

- A CLI that validates requests itself and so hides what the API answers. When
  testing, sending something invalid must show the API's own 400.
- Credentials beyond the development defaults baked in anywhere new. The API
  key defaults to `dev-api-key` only because that is already the documented dev
  value, and it can be overridden.

## Approaches considered

| Approach | Trade-off | Decision |
|---|---|---|
| **Go, `cmd/notifyctl`** | Same language, lint, tests and CI as the rest of the repo. The Dockerfile already builds `./cmd/...`, so the binary lands in the image with no change and runs through `docker compose run`. Pretty terminal output takes a bit more code than in Python. | **Chosen** by the owner. |
| Python (e.g. `rich` + `httpx`) | Quick to write and very presentable. But it adds a second toolchain, its own dependencies, lint and CI job, and still needs its own image to avoid requiring a local Python. | Rejected: more upkeep for no capability Go lacks. |
| Extend `docs/demo/helpers.sh` | Already exists. Depends on bash and `jq`, awkward on Windows (the owner's machine), and brittle as options grow. | Rejected. |

## Design

### Configuration

Each address comes from a flag, else an environment variable, else a default
that works from the host:

| Flag | Env | Default |
|---|---|---|
| `--api` | `NOTIFYCTL_API` | `http://localhost:8080` |
| `--api-key` | `NOTIFYCTL_API_KEY` | `dev-api-key` |
| `--receiver` | `NOTIFYCTL_RECEIVER` | `http://localhost:8090` |
| `--prometheus` | `NOTIFYCTL_PROMETHEUS` | `http://localhost:9090` |
| `--json` | — | off |
| `--no-color` | `NO_COLOR` | colour when stdout is a terminal |

The webhook recipient built by `--mode` is always
`http://fakereceiver:8090/hook?...`, because it is the **worker** that calls it,
from inside the compose network, wherever the CLI itself runs. A
`--receiver-url-for-worker` flag (default that value) covers other setups.

A `notifyctl` service is added to `docker-compose.yml` under a `tools` profile,
same image, `entrypoint: ["/app/notifyctl"]`, with the env vars pointing at the
service names (`http://api:8080`, ...). Usage:
`docker compose run --rm notifyctl send --mode ok`.

### Commands

- `send` — submit one notification.
  - `--channel webhook|email` (default `webhook`).
  - `--mode ok|fail_first|400|500|timeout` builds a fake-receiver URL
    (`ok` → 200; `fail_first` → 500 for the first `n` tries, then 200; `400` →
    permanent, `dead` at once; `500` and `timeout` → retried through every
    tier, then `dead`);
    `--n` sets `n` for `fail_first` (default 1).
  - `--to <url|email>` sets any recipient instead (mutually exclusive with `--mode`).
  - `--payload '<json>'` (default: a small object with a timestamp). For email,
    `--subject` and `--body` fill the payload (defaults provided).
  - `--key` sets the `Idempotency-Key`; generated if absent. Printing the key
    lets the user resend with it to show `200` + `Idempotent-Replayed: true`,
    or with a different body to show `422`.
  - `--follow` polls `GET` until `delivered` or `dead` (see `follow` below).
  - Prints the HTTP status, the replayed header if present, the id and status.
- `status <id>` — status and every attempt (number, result, HTTP status, error, duration, time).
- `follow <id>` — print a line each time the status or attempt count changes,
  polling every second (`--interval`), until terminal or `--timeout`
  (default 15 min: the 500 mode takes about 11). Ends with the `status` view.
- `burst <n>` — send n notifications (`--mode`, default `ok`; `--concurrency`,
  default 20), then poll them until all are terminal or `--timeout`. Prints
  progress and a summary: accepted, rejected, delivered, dead, still in flight
  at timeout. "Lost" is reported as accepted minus terminal at timeout, which is
  the number the README's demo talks about.
- `metrics` — query Prometheus's HTTP API (`/api/v1/query`) for:
  `sum by (channel)` of `notif_accepted_total`, `notif_delivered_total`,
  `notif_dead_total`; `sum by (result)` of `notif_delivery_attempts_total`;
  `sum(notif_consumer_lag)`; p50/p99 of `notif_e2e_delivery_seconds` over the
  last 5 minutes. Counters are totals since the services started, and the
  output says so. Prometheus scrapes every 5 s, so something sent a moment ago
  may not show yet; the output prints the query time. If Prometheus is
  unreachable, say that plainly.
- `receiver stats` / `receiver reset` — the fake receiver's `/stats`
  (received, unique, duplicates) and `POST /reset`.
- `health` — `GET /healthz` and `/readyz` of the API.

### Output and exit codes

Statuses come from the API: `accepted`, `delivering`, `retrying`, `delivered`
and `dead` (the last two are terminal). Human output: one line per event,
coloured status words (green `delivered`, yellow the in-flight ones, red `dead`
and errors). `--json` prints the API's JSON (or a
JSON summary for `burst`/`metrics`) and nothing else on stdout.

| Exit code | Meaning |
|---|---|
| 0 | success; for `follow`/`send --follow`, ended `delivered` |
| 1 | the request was rejected (4xx/5xx), or ended `dead` |
| 2 | usage error (bad flags) |
| 3 | could not reach a service, or `--timeout` hit before a terminal state |

For `burst`, exit 0 only if every accepted notification is terminal and the
count of dead matches what the mode predicts: none for `ok`, and for
`fail_first` with `n` ≤ 3; all for `400`, `500`, `timeout`, and for
`fail_first` with `n` ≥ 4 (a notification gets at most 4 attempts).
`burst --timeout` defaults to 15 min, like `follow`; `ok` and `fail_first`
finish well within a minute.

### Code layout

- `cmd/notifyctl/main.go` — flag parsing and command dispatch, stdlib `flag`
  with one `FlagSet` per subcommand (no new dependency).
- `internal/cli/` — an API client, a receiver client, a Prometheus client, and
  the output formatting, so the logic is testable without the binary.
- The CLI defines its own small request/response structs. The API's are
  unexported, and importing `internal/api` would pull in the store. The
  contract is kept honest by `docs/api.md` and, later, the integration tests.

### `docs/api.md`

- Authentication (`Authorization: Bearer`), which routes need it.
- `POST /v1/notifications`: headers (`Idempotency-Key` rules: 1–255 printable
  ASCII), body per channel (webhook URL; email address plus `subject` and
  `body`), 1 MiB limit, unknown fields rejected; responses 202, 200 +
  `Idempotent-Replayed`, 400 (with `field`), 401, 413, 422, 500.
- `GET /v1/notifications/{id}`: full response shape, attempt fields, statuses
  and what each means; 400, 401, 404.
- `GET /healthz`, `GET /readyz` (503 when Postgres is down), `GET /metrics`
  with the metric list.
- The webhook a receiver gets: headers and signature (link to the README section).
- The fake receiver's modes and `/stats`, `/reset`, as a testing aid.
- A `notifyctl` section: install/run, configuration, each command with an example.
- The README links to it from "Run it" and gains a short "Try it with notifyctl" block.

## Testing

The owner asked for unit and integration tests **as a later step**, not in this
first one. This first step is verified by running each command by hand against
`docker compose up` and recording the result. Planned next:

- Unit: flag parsing and validation, URL building for modes, output formatting,
  exit-code mapping, `burst` summary logic, all against `httptest` servers.
- Integration (`-tags=integration`): the CLI's clients against the in-process
  pipeline from `test/e2e`, covering send → delivered, fail_first → retry →
  delivered, 400 → dead, the idempotent replay and the 422.

## Left to the builder

- Exact wording and colours of the human output.
- Generated key format (e.g. `notifyctl-<random>`).
- Default payload content.
