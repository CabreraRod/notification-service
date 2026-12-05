# ADR-0002: At-least-once delivery with idempotency at every hop

- Status: accepted
- Date: 2026-12-04

## Context

Exactly-once delivery to an external HTTP endpoint is impossible: if the
receiver processed a request but the response was lost (timeout, crash,
network split), the sender cannot know, and must either retry (possible
duplicate) or give up (possible loss). We choose to retry rather than give
up, so we must make duplicates harmless. (Retrying protects against losses in
the service; it does not make up for a store that drops acked data. The
durability assumptions are in the README.)

## Decision

Delivery is **at-least-once**, and duplicates are absorbed at each hop:

1. **API intake.** `Idempotency-Key` is unique in Postgres. The same key and
   body returns the original notification (`200`, `Idempotent-Replayed: true`);
   the same key with a different body is rejected (`422`). The request hash is
   computed over canonical JSON, so key order does not matter.
2. **Kafka → worker.** Every message names the attempt it asks for. The worker
   claims it with one conditional `UPDATE` (`store.ClaimAttempt`):
   - `accepted`/`retrying` with `attempt_count = n-1` → normal case;
   - `delivering` with `attempt_count = n` → re-running an attempt whose worker
     died mid-way (its offset was never committed);
   - anything else (delivered, dead, stale or duplicate message) → skip.
3. **Ordering on failure.** The follow-up message (retry tier or DLQ) is
   published and acked **before** the status changes. A crash in between
   re-runs the attempt; the reverse order could leave a `retrying`
   notification with no retry message anywhere.
4. **Offsets** are committed only after a record was handled.
5. **Receivers** get a stable `X-Notification-Id` (and, for email, a stable
   `Message-ID`) and are told to dedupe on it. Requests are HMAC-signed over
   `timestamp.body` so a captured request cannot be replayed later.

## Consequences

- A receiver can see the same notification more than once (worker crash after
  the HTTP call, relay republish). The chaos run measures how often.
- Ordering is per notification only; notifications are not ordered relative to
  each other, and a retried notification can arrive after a newer one.
- Duplicate or stale messages cost one indexed `UPDATE` and are dropped.

## Evidence

- `TestCreate_SameKeySameHash_ReturnsOriginal`, `TestCreate_SameKeyDifferentHash_Conflict`, `TestCreate_ConcurrentSameKey`
- `TestClaimAttempt_*` (`internal/store/attempts_integration_test.go`)
- `TestDuplicateDispatchWhileRetrying_NoSecondChain`, `TestCrashAfterClaim_RedeliveryCompletes`, `TestCrashAfterRetryPublish_BeforeComplete` (`internal/dispatch`)
- `TestE2E_DuplicateDispatch_NoDoubleDelivery` (`test/e2e`)
- Duplicate count seen by the receiver under faults: `chaos/last-run.json` (`receiver_duplicates`)
