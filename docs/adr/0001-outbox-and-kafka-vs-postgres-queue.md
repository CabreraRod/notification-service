# ADR-0001: Transactional outbox + Kafka instead of a Postgres-only queue

- Status: accepted
- Date: 2026-12-04

## Context

The API must accept a notification and guarantee it is eventually attempted,
even if a process crashes right after answering `202`. Delivery happens in
other processes, which must be able to scale out and retry independently.

## Decision

The API writes the `notifications` row and an `outbox` row in **one Postgres
transaction** (`internal/store/notifications.go`). A separate relay
(`internal/outbox/relay.go`) claims unpublished rows with
`FOR UPDATE SKIP LOCKED`, publishes them to Kafka (Redpanda locally), waits for
the broker ack, and only then sets `published_at`. Workers consume Kafka.

## Alternatives

| Option | Why not |
|---|---|
| Postgres only: workers poll a table with `SKIP LOCKED` | Simplest and strongly consistent, but no broker-based fan-out, retry tiers become ad hoc tables, and the database carries every poll. A good choice for a smaller system. |
| API writes to the DB, then publishes to Kafka directly | A dual write: a crash between the two loses the message, or publishes one for a rolled-back row. |
| Postgres + Redis Streams | Lighter than Kafka, but weaker durability story and less common in job descriptions. |
| CDC (Debezium) instead of a polling relay | No polling, but adds Kafka Connect to run and operate. Polling is enough at this scale (v2 item). |

## Consequences

- No accepted notification is lost because of a crash between "saved" and
  "queued": they are the same commit. This assumes a Postgres commit is
  durable (`synchronous_commit=on`, the default) and that a broker ack is
  durable (`acks=all` on a topic whose replicas fsync, or enough of them).
  The local compose stack meets the first but not the second: one Redpanda
  broker, replication factor 1, write caching on. See the README's durability
  assumptions.
- The relay publishes **at least once**. A crash after the broker ack but
  before the `UPDATE` commits republishes the batch. Consumers must be
  idempotent (ADR-0002).
- Relays scale horizontally: `SKIP LOCKED` hands each instance different rows.
- Outbox lag (count and oldest age) becomes the key health signal of the
  relay: the API keeps answering `202` while a dead relay lets work pile up.
- Published rows are deleted after a retention window (`OUTBOX_RETENTION`).

## Evidence

- `TestCreate_InsertsNotificationAndOutboxRow`, `TestCreate_ConcurrentSameKey` (`internal/store`)
- `TestPublishBatch_PublisherError_LeavesRowsUnpublished`, `TestPublishBatch_ConcurrentRelaysSkipLocked` (`internal/outbox`)
- `TestE2E_RelayRestart_NoLoss` (`test/e2e`)
- Chaos run report: `chaos/last-run.json` (relay and Redpanda killed/restarted under load)
