# API reference

The HTTP API of `cmd/api`, plus the tools around it for trying it out: the fake
webhook receiver and the `notifyctl` CLI. Every example below was run against
`docker compose up`; ids and times will differ on your machine.

The same API is described in OpenAPI 3.0 in
[`openapi/openapi.yaml`](../openapi/openapi.yaml). The running API serves it at
`GET /openapi.yaml` and renders it with Swagger UI at `GET /docs`
(http://localhost:8080/docs locally): click **Authorize**, enter `dev-api-key`,
and **Try it out** sends real requests. Its assets are built into the binary, so
it works offline. The tests in `internal/api` keep the spec and the code in
step: a route missing from the spec, a documented response the handlers never
produce, or a response that doesn't match its schema fails them.

- [Authentication](#authentication)
- [POST /v1/notifications](#post-v1notifications)
- [GET /v1/notifications/{id}](#get-v1notificationsid)
- [Health and metrics](#health-and-metrics)
- [What a webhook receiver gets](#what-a-webhook-receiver-gets)
- [The fake receiver](#the-fake-receiver)
- [notifyctl](#notifyctl)

## Authentication

Routes under `/v1` need the API key as a bearer token:

```
Authorization: Bearer dev-api-key
```

`dev-api-key` is the local development key from `docker-compose.yml`; the API
reads it from `API_KEY`. A missing or wrong key gets:

```
HTTP/1.1 401 Unauthorized
Www-Authenticate: Bearer realm="notification-service"

{"error":"missing or invalid API key"}
```

`/healthz`, `/readyz`, `/metrics`, `/openapi.yaml` and `/docs` need no key.

## Errors

Every error body has the same shape. `field` names what was wrong when there
is one field to blame (`body` when the body itself is unusable) and is left out
otherwise:

```json
{"error": "must be an absolute http or https URL", "field": "recipient"}
```

## POST /v1/notifications

Accepts a notification for delivery. The notification and its outbox row are
written in one transaction, so `202` means it will be delivered or end `dead`;
it is never lost (see the README's guarantees and their assumptions).

### Headers

| Header | Required | Rules |
|---|---|---|
| `Authorization` | yes | `Bearer <API key>` |
| `Idempotency-Key` | yes | 1–255 printable ASCII characters (0x20–0x7E). Unique per notification: see below. |
| `Content-Type` | no | The body is read as JSON whatever this says. |

### Body

At most 1 MiB. Unknown fields and anything after the JSON object are rejected,
so typos fail loudly.

| Field | Type | Rules |
|---|---|---|
| `channel` | string | `webhook` or `email` |
| `recipient` | string | webhook: an absolute `http` or `https` URL. email: a bare address like `user@example.com` (no display name). |
| `payload` | object | Required, must be a JSON object. For email it must contain `subject` and `body`, both strings. |

For a webhook, `payload` is the body POSTed to the recipient, as given. For
email, `subject` and `body` become the message's subject and plain-text body.

```sh
curl -i -X POST localhost:8080/v1/notifications \
  -H "Authorization: Bearer dev-api-key" \
  -H "Idempotency-Key: docs-ex-2" \
  -H "Content-Type: application/json" \
  -d '{"channel":"webhook","recipient":"http://fakereceiver:8090/hook","payload":{"order":"123"}}'
```

```
HTTP/1.1 202 Accepted

{"id":"51b9862c-2a95-4f8d-a016-58d31a4ac8a3","status":"accepted"}
```

### Idempotency

The key and a fingerprint of the body (channel, recipient and payload, with
payload keys in any order) are stored together.

- **Same key, same body:** `200 OK` with `Idempotent-Replayed: true`, the
  original id and its *current* status. Nothing new is created. Safe to retry
  after a timeout.

  ```
  HTTP/1.1 200 OK
  Idempotent-Replayed: true

  {"id":"51b9862c-2a95-4f8d-a016-58d31a4ac8a3","status":"delivered"}
  ```

- **Same key, different body:** `422`, nothing created.

  ```
  HTTP/1.1 422 Unprocessable Entity

  {"error":"this key was already used with a different request body","field":"Idempotency-Key"}
  ```

Concurrent requests with the same key resolve to one notification.

### Responses

| Status | When |
|---|---|
| `202 Accepted` | Created. Body: `{"id","status":"accepted"}`. |
| `200 OK` | Replay of an accepted request (header `Idempotent-Replayed: true`). |
| `400 Bad Request` | Validation failed; `field` says where. Examples below. |
| `401 Unauthorized` | Missing or wrong API key. |
| `413 Request Entity Too Large` | Body over 1 MiB (`field`: `body`). |
| `422 Unprocessable Entity` | Key reused with a different body. |
| `500 Internal Server Error` | The database failed (for example during a restart). Nothing was accepted; retrying with the same key is safe. |

Some `400` bodies, as the API returns them:

| Request | Response body |
|---|---|
| no `Idempotency-Key` | `{"error":"header is required","field":"Idempotency-Key"}` |
| `"channel":"sms"` | `{"error":"must be \"webhook\" or \"email\"","field":"channel"}` |
| webhook to `not-a-url` | `{"error":"must be an absolute http or https URL","field":"recipient"}` |
| email without `payload.body` | `{"error":"is required and must be a string for email","field":"payload.body"}` |
| an extra field `"extra":1` | `{"error":"invalid JSON: json: unknown field \"extra\"","field":"body"}` |

## GET /v1/notifications/{id}

A notification's current status and every delivery attempt, oldest first.

```sh
curl localhost:8080/v1/notifications/16030a68-2ead-4464-884b-9fcae9bb16b0 \
  -H "Authorization: Bearer dev-api-key"
```

This one was sent to `?mode=fail_first&n=1`: the first attempt got a 500, the
retry 10 s later succeeded.

```json
{
  "id": "16030a68-2ead-4464-884b-9fcae9bb16b0",
  "channel": "webhook",
  "recipient": "http://fakereceiver:8090/hook?mode=fail_first&n=1",
  "status": "delivered",
  "attempt_count": 2,
  "created_at": "2026-12-10T04:20:52.418887Z",
  "updated_at": "2026-12-10T04:21:01.057184Z",
  "attempts": [
    {"attempt": 1, "result": "retryable_error", "http_status": 500, "error": "HTTP 500",
     "duration_ms": 3, "created_at": "2026-12-10T04:20:52.516743Z"},
    {"attempt": 2, "result": "success", "http_status": 200, "error": null,
     "duration_ms": 0, "created_at": "2026-12-10T04:21:01.057184Z"}
  ]
}
```

| Field | Meaning |
|---|---|
| `status` | See the table below. |
| `attempt_count` | Attempts claimed so far, including one in progress. |
| `attempts[].result` | `success`, `retryable_error` (will be retried if attempts remain) or `permanent_error` (goes straight to `dead`). |
| `attempts[].http_status` | The receiver's status code; `null` for email and for attempts with no response (timeout, connection refused). |
| `attempts[].error` | What went wrong, `null` on success. |
| `attempts[].duration_ms` | How long the attempt took. |

Statuses:

| Status | Meaning | Terminal |
|---|---|---|
| `accepted` | Stored; not yet picked up by a worker. | no |
| `delivering` | A worker is attempting it now. | no |
| `retrying` | An attempt failed with a retryable error; waiting in a retry tier. | no |
| `delivered` | The webhook answered 2xx, or the SMTP server accepted the email. | yes |
| `dead` | A permanent error, or 4 attempts failed. The message is on `notifications.dlq`. | yes |

![Status lifecycle: accepted → delivering → delivered, retrying (back to delivering after 10s, 1m, 10m) or dead](diagrams/status-lifecycle.png)

Which failures are retried: webhook 5xx, 408, 429, timeouts (5 s) and
connection errors; SMTP 4xx. Everything else is permanent. Retries wait about
10 s, 1 min and 10 min (±20%), so a notification gets at most 4 attempts.

| Status | When |
|---|---|
| `200 OK` | Found. |
| `400 Bad Request` | The id is not a UUID (`field`: `id`). |
| `401 Unauthorized` | Missing or wrong API key. |
| `404 Not Found` | `{"error":"notification not found"}` |

## Health and metrics

| Endpoint | Answer |
|---|---|
| `GET /healthz` | Always `200 {"status":"ok"}` while the process runs. |
| `GET /readyz` | `200 {"status":"ready"}` when Postgres answers, else `503 {"status":"unavailable"}`. |
| `GET /metrics` | Prometheus metrics of the API. The relay serves its own on `:9101/metrics`, the worker on `:9102/metrics`. |

The service's own metrics (Prometheus scrapes all three every 5 s):

| Metric | Type | Labels | Served by |
|---|---|---|---|
| `notif_accepted_total` | counter | `channel` | api. Idempotent replays are not counted. |
| `notif_http_request_duration_seconds` | histogram | `route`, `method`, `code` | api |
| `notif_delivery_attempts_total` | counter | `channel`, `result` | worker |
| `notif_delivered_total` | counter | `channel` | worker |
| `notif_dead_total` | counter | `channel` | worker |
| `notif_e2e_delivery_seconds` | histogram | `channel` | worker: from acceptance to successful delivery, retries included |
| `notif_consumer_lag` | gauge | `group`, `topic`, `partition` | records not yet committed by a worker consumer group |

A labelled series appears only after its first increment, so a service that
just started exports none of these counters until it does something.

## What a webhook receiver gets

The worker POSTs the notification's `payload` as the body, with:

```
Content-Type: application/json
User-Agent: notification-service
X-Notification-Id: <id>          same on every retry: dedupe on it
X-Timestamp: <unix seconds>      when this attempt was signed
X-Signature: sha256=<hex HMAC-SHA256(secret, "<X-Timestamp>.<raw body>")>
```

The README's [Verifying a webhook](../README.md#verifying-a-webhook) section
says how to check the signature. Delivery is at least once: a receiver can see
the same `X-Notification-Id` more than once and must treat that as one
notification. Emails carry `Message-ID: <<id>@notification-service>` and
`X-Notification-Id`.

## The fake receiver

`cmd/fakereceiver` (port 8090) is the webhook target for tests and demos. It
verifies signatures and is told how to answer by `?mode=` on the recipient URL.
Inside the compose network the worker reaches it as `http://fakereceiver:8090`.

| Recipient | Answer | Ends |
|---|---|---|
| `http://fakereceiver:8090/hook?mode=ok` | 200 | `delivered` after 1 attempt |
| `…/hook?mode=fail_first&n=<k>` | 500 for the first k requests of a notification, then 200 | `delivered` after k+1 attempts if k ≤ 3, else `dead` |
| `…/hook?mode=400` | 400 | `dead` after 1 attempt (permanent) |
| `…/hook?mode=500` | 500 | `dead` after 4 attempts, about 11 min |
| `…/hook?mode=timeout` | hangs 30 s, past the 5 s timeout | `dead` after 4 attempts, about 11 min |

| Endpoint | Answer |
|---|---|
| `GET /stats` | `{"received":10,"unique":10,"duplicates":0}`: 2xx answers given, distinct notification ids among them, and the difference. |
| `POST /reset` | `204`; clears the counters. |

## notifyctl

`notifyctl` is a CLI for trying all of the above by hand: send a notification,
watch it retry, send a burst and check none got lost, read the metrics. It only
uses the HTTP endpoints on this page.

![notifyctl: each command and menu section, and the service it talks to (API, Prometheus or the fake receiver)](diagrams/notifyctl.png)

### Running it

From the compose network, with nothing installed but Docker (the image built by
`docker compose up --build` contains it):

```sh
docker compose run --rm notifyctl send --mode fail_first --follow
```

With a Go toolchain, from the host:

```sh
go run ./cmd/notifyctl send --mode fail_first --follow
# or: go build -o notifyctl ./cmd/notifyctl
```

With no command, in a terminal, `notifyctl` opens a full-screen menu (also
`notifyctl ui`). It takes the same global flags and environment variables:

| Key | |
|---|---|
| ↑/↓ or 1–6, Enter | pick a section and open it |
| Esc | back to the menu; stops watching (the notification carries on) or waiting for a burst |
| q (in the menu), Ctrl+C | quit |

The sections are: **Send a webhook** (choose the fake-receiver mode, then it is
followed until `delivered` or `dead`), **Send an email** (To, Subject, Body;
Tab moves between them), **Look up a notification** (starts with the last one
sent), **Burst** (how many, ←/→ for the mode, a progress bar, then the same
verdict as `burst`), **Metrics** (as `metrics`, refreshed every 5 s; r refreshes
now) and **Fake receiver** (as `receiver stats`; r resets the counters). The
header shows whether the API, the fake receiver and Prometheus answer; the
footer shows the totals. Without a terminal (a pipe, a script), `notifyctl ui`
exits 2: use the commands there.

### Configuration

Flags go before or after the command name. A flag beats its environment
variable, which beats the default. The defaults reach `docker compose up` from
the host; the compose service sets the environment to the service names.

| Flag | Environment | Default |
|---|---|---|
| `--api` | `NOTIFYCTL_API` | `http://localhost:8080` |
| `--api-key` | `NOTIFYCTL_API_KEY` | `dev-api-key` |
| `--receiver` | `NOTIFYCTL_RECEIVER` | `http://localhost:8090` |
| `--prometheus` | `NOTIFYCTL_PROMETHEUS` | `http://localhost:9090` |
| `--receiver-url-for-worker` | | `http://fakereceiver:8090` |
| `--json` | | off: print JSON only, on stdout |
| `--no-color` | `NO_COLOR` | colours when stdout is a terminal |

`--receiver-url-for-worker` is the fake receiver as the **worker** reaches it,
used to build webhook URLs for `--mode`. The worker is the one calling it, so
it stays `http://fakereceiver:8090` wherever `notifyctl` runs.

### Commands

**`send`**: submit one notification and print the API's answer.

```
$ notifyctl send --mode fail_first --follow
HTTP 202  key notifyctl-e13b3d6c-…  id 22df9e1e-…  status accepted
  01:11:18  accepted
  01:11:19  retrying    #1 retryable_error 500      1ms  01:11:18  HTTP 500
  01:11:30  delivered   #2 success         200      0ms  01:11:30
```

| Flag | Default | |
|---|---|---|
| `--channel` | `webhook` | `webhook` or `email` |
| `--mode` | `ok` | fake receiver mode: `ok`, `fail_first`, `400`, `500`, `timeout` |
| `--n` | 1 | for `fail_first`: how many requests fail first |
| `--to` | | any recipient instead of `--mode`: a URL, or an address for email (required for email) |
| `--payload` | `{"sent_by":"notifyctl","at":"<now>"}` | the payload, sent as given, even if invalid: you see the API's answer |
| `--subject`, `--body` | `Hello from notifyctl`, `Sent by notifyctl.` | email payload |
| `--key` | a new `notifyctl-<uuid>` | Idempotency-Key. Send twice with the same key and payload for a replay, with another payload for a 422. |
| `--follow` | off | then follow it, as `follow` does |
| `--interval`, `--timeout` | 1s, 15m | for `--follow` |

```sh
notifyctl send --key demo-1 --payload '{"a":1}'   # 202
notifyctl send --key demo-1 --payload '{"a":1}'   # 200 replayed
notifyctl send --key demo-1 --payload '{"a":2}'   # 422
notifyctl send --channel email --to user@example.com   # then open Mailpit, http://localhost:8025
```

**`status <id>`**: the notification and every attempt.

**`follow <id>`**: a line each time the status or attempt count changes, until
`delivered` or `dead`, then the full view. `--interval` (1s), `--timeout`
(15m: the `500` and `timeout` modes take about 11 min to end `dead`). If the
API cannot be reached on the first try, it stops at once (exit 3); if it goes
away later, as during a restart, it keeps trying until `--timeout`.

**`burst <n>`**: send n webhooks at once (`--concurrency`, default 20), then
wait until each is `delivered` or `dead` and compare with what the mode
predicts. `--mode` (default `ok`), `--n`, `--interval`, `--timeout`.

```
$ notifyctl burst 200
sending 200 to http://fakereceiver:8090/hook?mode=ok ...
  01:14:39  delivered 67/200  dead 0  in flight 133
  01:14:40  delivered 200/200  dead 0  in flight 0

sent 200, accepted 200, rejected 0, delivered 200, dead 0, in flight 0
as expected: all delivered
```

`burst 20 --mode 400` expects all 20 `dead` and exits 0 when they are. A wait
that ends with notifications still in flight reports them as in flight, not
lost: the pipeline may still finish them (check with `status`).

**`metrics`**: counters by channel, attempts by result, consumer lag, and the
end-to-end p50/p99 of the last 5 minutes, from Prometheus.

```
$ notifyctl metrics
             accepted  delivered       dead
webhook           100        100         21
email               0          1          0
total             100        101         21

attempts   success 101  retryable_error 160  permanent_error 21
consumer lag  53
end to end (last 5 min)  p50 191ms  p99 486ms
```

Counters are totals since each service started and reset when it restarts.
Prometheus scrapes every 5 s, so something sent a moment ago may not show yet;
right after a restart of Prometheus it can show the old totals for up to 5
minutes. `—` means no data (nothing delivered in the last 5 minutes). Consumer
lag includes notifications waiting in a retry tier, which is normal while
retries are pending.

**`receiver stats`** / **`receiver reset`**: the fake receiver's counters, or
clear them. `duplicates` above 0 means some notification was delivered more
than once (allowed: delivery is at least once).

**`health`**: `/healthz` and `/readyz` of the API.

### Exit codes

| Code | Meaning |
|---|---|
| 0 | Success. For `follow` and `send --follow`: ended `delivered`. For `burst`: everything finished as the mode predicts. |
| 1 | The API rejected the request (4xx/5xx), a followed notification ended `dead`, or a burst did not come out as predicted. |
| 2 | Usage error: bad flags or arguments. |
| 3 | A service could not be reached, `--timeout` ran out, or Ctrl+C. |

With `--json`, stdout carries only JSON (the API's answer, the final
notification, or a summary for `burst` and `metrics`) and messages go to
stderr, so the output can be piped to `jq`.
