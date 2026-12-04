# notification-service

A notification delivery service in Go: an HTTP API accepts notifications, a transactional
outbox in Postgres feeds Kafka (Redpanda), and workers deliver them to webhooks
(HMAC-signed) and email with retries, a dead-letter queue and full observability.

> Work in progress. Design: [docs/superpowers/specs/2026-12-04-notification-service-design.md](docs/superpowers/specs/2026-12-04-notification-service-design.md).
