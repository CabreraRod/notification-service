// Package dispatch is the worker side of delivery: the idempotent processor
// that makes one delivery attempt per Kafka message, and the consumers that
// feed it.
package dispatch

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"notification-service/internal/delivery"
	"notification-service/internal/message"
	"notification-service/internal/store"
	"notification-service/internal/telemetry"
)

// AttemptStore is the persistence the processor needs.
type AttemptStore interface {
	ClaimAttempt(ctx context.Context, id uuid.UUID, attempt int) (store.Notification, bool, error)
	CompleteAttempt(ctx context.Context, rec store.AttemptRecord, next store.Status) (applied bool, err error)
}

// FailureRouter decides where a failed attempt goes (next retry tier or the
// DLQ), publishes the message there, waits for the broker ack, and returns
// the status the notification should move to.
type FailureRouter interface {
	Route(ctx context.Context, n store.Notification, attempt int, res delivery.Result) (store.Status, error)
}

// Processor handles one dispatch/retry message.
type Processor struct {
	store      AttemptStore
	deliverers map[store.Channel]delivery.Deliverer
	router     FailureRouter
	logger     *slog.Logger
}

// NewProcessor returns a processor delivering through deliverers by channel.
func NewProcessor(st AttemptStore, deliverers map[store.Channel]delivery.Deliverer, router FailureRouter, logger *slog.Logger) *Processor {
	return &Processor{store: st, deliverers: deliverers, router: router, logger: logger}
}

// Handle makes the delivery attempt msg asks for. A nil return means the
// message is finished with and its offset may be committed; an error means
// "retry this same message" (nothing was lost or recorded as done).
//
// Order matters, and every step is safe to repeat if we crash after it:
//
//  1. claim     — compare-and-set; duplicates and stale messages stop here.
//  2. deliver   — the external side effect (at-least-once).
//  3. route     — on failure, publish to the retry tier or DLQ and wait for
//     the ack BEFORE touching the status. A crash here re-runs
//     the attempt; it never loses the notification.
//  4. complete  — record the attempt and the new status in one transaction.
func (p *Processor) Handle(ctx context.Context, msg message.Message) (err error) {
	ctx, span := otel.Tracer(telemetry.TracerName).Start(ctx, "notification.deliver",
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(
			attribute.String("notification.id", msg.NotificationID.String()),
			attribute.Int("notification.attempt", msg.Attempt),
		))
	defer func() {
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
		}
		span.End()
	}()
	log := p.logger.With("notification_id", msg.NotificationID, "attempt", msg.Attempt)

	n, ok, err := p.store.ClaimAttempt(ctx, msg.NotificationID, msg.Attempt)
	if err != nil {
		return err
	}
	if !ok {
		log.InfoContext(ctx, "skipping duplicate or stale message")
		return nil
	}

	var res delivery.Result
	if deliverer, found := p.deliverers[n.Channel]; found {
		res = deliverer.Deliver(ctx, n)
	} else {
		// For example email while SMTP_ADDR is unset. Returning an error would
		// retry this record forever and block its whole partition; dead-letter it.
		res = delivery.Result{Outcome: delivery.Permanent,
			Err: fmt.Errorf("no deliverer configured for channel %q", n.Channel)}
	}
	span.SetAttributes(
		attribute.String("notification.channel", string(n.Channel)),
		attribute.String("delivery.result", res.Outcome.ResultString()),
	)
	if res.Err != nil {
		span.SetStatus(codes.Error, res.Err.Error())
	}

	next := store.StatusDelivered
	if res.Outcome != delivery.Success {
		next, err = p.router.Route(ctx, n, msg.Attempt, res)
		if err != nil {
			return fmt.Errorf("route failed attempt: %w", err)
		}
	}

	applied, err := p.store.CompleteAttempt(ctx, attemptRecord(n, msg.Attempt, res), next)
	if err != nil {
		return err
	}
	recordMetrics(n, res, next, applied)
	if !applied {
		log.InfoContext(ctx, "attempt finished, but another worker had already moved the status on",
			"channel", n.Channel, "result", res.Outcome.ResultString())
		return nil
	}
	log.InfoContext(ctx, "attempt finished", "channel", n.Channel, "result", res.Outcome.ResultString(),
		"http_status", res.HTTPStatus, "duration_ms", res.Duration.Milliseconds(), "status", next)
	return nil
}

func attemptRecord(n store.Notification, attempt int, res delivery.Result) store.AttemptRecord {
	rec := store.AttemptRecord{
		NotificationID: n.ID,
		Attempt:        attempt,
		Result:         res.Outcome.ResultString(),
		Duration:       res.Duration,
	}
	if res.HTTPStatus != 0 {
		status := res.HTTPStatus
		rec.HTTPStatus = &status
	}
	if res.Err != nil {
		msg := res.Err.Error()
		rec.Error = &msg
	}
	return rec
}

// recordMetrics counts a completed attempt. It runs only after the attempt
// was recorded, so skipped duplicates and failed completions are not counted.
//
// Every recorded attempt counts (the delivery really happened). The final
// outcomes (delivered, dead, end-to-end latency) count only if this attempt
// actually moved the status: when two workers ran the same attempt, the
// second's completion changes nothing and must not count a second delivery.
func recordMetrics(n store.Notification, res delivery.Result, next store.Status, applied bool) {
	channel := string(n.Channel)
	telemetry.DeliveryAttemptsTotal.WithLabelValues(channel, res.Outcome.ResultString()).Inc()
	if !applied {
		return
	}
	switch next {
	case store.StatusDelivered:
		telemetry.DeliveredTotal.WithLabelValues(channel).Inc()
		telemetry.E2EDeliverySeconds.WithLabelValues(channel).Observe(time.Since(n.CreatedAt).Seconds())
	case store.StatusDead:
		telemetry.DeadTotal.WithLabelValues(channel).Inc()
	}
}
