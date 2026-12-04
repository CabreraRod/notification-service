# notification-service

A notification delivery service in Go: an HTTP API accepts notifications, a transactional
outbox in Postgres feeds Kafka (Redpanda), and workers deliver them to webhooks
(HMAC-signed) and email with retries, a dead-letter queue and full observability.

> Work in progress. Design: [docs/superpowers/specs/2026-12-04-notification-service-design.md](docs/superpowers/specs/2026-12-04-notification-service-design.md).

## Run it

Requires Docker with Compose v2.

```sh
docker compose up --build
```

This starts Postgres, applies the migrations and starts the API on `localhost:8080`.
The development API key is `dev-api-key`.

```sh
# Submit a notification (202 the first time, 200 + Idempotent-Replayed: true on retry,
# 422 if the same key is reused with a different body).
curl -i -X POST localhost:8080/v1/notifications \
  -H "Authorization: Bearer dev-api-key" \
  -H "Idempotency-Key: order-123" \
  -H "Content-Type: application/json" \
  -d '{"channel":"webhook","recipient":"http://fakereceiver:8090/hook","payload":{"hello":"world"}}'

# Read its status and delivery attempts.
curl localhost:8080/v1/notifications/<id> -H "Authorization: Bearer dev-api-key"
```

## Tests

```sh
go test ./...                      # unit tests
go test -tags=integration ./...    # integration tests (needs Docker; uses Testcontainers)
```
