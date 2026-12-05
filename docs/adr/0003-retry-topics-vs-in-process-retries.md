# ADR-0003: Tiered retry topics instead of in-process retries

- Status: accepted
- Date: 2026-12-04

## Context

Receivers fail in ways that heal (5xx, 408, 429, timeouts, connection errors)
and in ways that don't (other 4xx, invalid recipients). Retries must survive
restarts, must not block healthy traffic, and must back off so a recovering
receiver is not hammered.

## Decision

- Classification per channel (`webhook.Classify`, `email.Classify`):
  retryable = 5xx, 408, 429, network errors, SMTP 4xx; everything else is
  permanent.
- A retryable failure of attempt *n* is published to `notifications.retry.n`
  with a `not-before` header = now + delay·(1 ± 20% jitter). Default delays are
  10s, 1m, 10m (`RETRY_DELAYS`), so 4 attempts in total.
- Each tier has its **own consumer group**. Its consumer pauses the partition
  and sleeps until the head record is due (`dispatch.WaitUntilDue`). Records in
  one tier share one delay, so they become due roughly in offset order.
- Permanent failures and exhausted retries go to `notifications.dlq` with the
  error, result, attempt count and channel in headers; the notification
  becomes `dead`.

## Alternatives

| Option | Why not |
|---|---|
| Sleep and retry inside the worker | Lost on restart; holds a goroutine and the partition; one slow receiver delays everything behind it. |
| One retry topic, consumer re-publishes until due | Busy loops through the broker; ordering by due time is lost. |
| Delayed-message feature of another broker | Not available in Kafka; would change the broker choice for one feature. |
| Store retry state in Postgres and poll | Works (and is the ADR-0001 alternative), but duplicates the queue we already have. |

## Consequences

- Waiting retries are durable messages, visible as consumer lag per tier.
- A long tier delay never holds up first attempts or a faster tier.
- Within one topic, a partition delivers up to `WORKER_PARTITION_CONCURRENCY`
  records at once (default 8; same notification id: one at a time), committing
  a contiguous-offset watermark. A receiver that hangs (5 s timeout per
  attempt) delays the other notifications on its partition only once hanging
  records fill all its slots: about 19 hanging notifications/s across 12
  partitions (12 × 8 / 5 s), against about 2.4/s when each partition handled
  one record at a time. Measured with 100 healthy notifications/s
  (`loadtest/results/2026-12-05-head-of-line.md`): at 5 hanging/s the healthy
  median went from 43.3 s (one at a time) to 54 ms; at 30 hanging/s, above
  both limits, from 391.9 s to 16.5 s. This affects first attempts as much as
  retries.
  In a retry tier, a record waiting for its not-before time holds a slot. A
  per-host circuit breaker is the next step (README, v2).
- Jitter spreads retries after an outage. Tier delays are coarse by design:
  every message in a tier waits about the same time.
- Replaying a DLQ message is a deliberate operator action (v2: admin endpoint).

## Evidence

- `TestNext_*` (`internal/retry`), `TestClassify` (webhook and email)
- `TestRoute_*`, `TestWaitUntilDue_*` (`internal/dispatch`)
- `TestE2E_RetryThenSuccess`, `TestE2E_AlwaysFailing_EndsInDLQ`, `TestE2E_Permanent400_DeadAfterOne` (`test/e2e`)
- Per-partition concurrency: `TestWatermark_MarksOnlyContiguousPrefix`, `TestPauser_CountsOverlappingPauses`,
  `TestConsumer_SlowRecordDoesNotDelayFastRecordOnSamePartition`, `TestConsumer_WatermarkNeverCommitsPastUnfinishedOffset`
  (`internal/dispatch`), `TestE2E_HangingReceiverDoesNotDelayHealthyOne` (`test/e2e`; fails on the one-at-a-time consumer)
- `loadtest/hol.sh` and `loadtest/results/2026-12-05-head-of-line.md`: healthy-traffic latency with a hanging receiver, before and after
