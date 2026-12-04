// Package dispatch is the worker side of delivery: the idempotent processor
// that makes one delivery attempt per Kafka message, and the consumers that
// feed it.
package dispatch

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/google/uuid"

	"notification-service/internal/delivery"
	"notification-service/internal/message"
	"notification-service/internal/store"
)

// AttemptStore is the persistence the processor needs.
type AttemptStore interface {
	ClaimAttempt(ctx context.Context, id uuid.UUID, attempt int) (store.Notification, bool, error)
	CompleteAttempt(ctx context.Context, rec store.AttemptRecord, next store.Status) error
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
func (p *Processor) Handle(ctx context.Context, msg message.Message) error {
	log := p.logger.With("notification_id", msg.NotificationID, "attempt", msg.Attempt)

	n, ok, err := p.store.ClaimAttempt(ctx, msg.NotificationID, msg.Attempt)
	if err != nil {
		return err
	}
	if !ok {
		log.InfoContext(ctx, "skipping duplicate or stale message")
		return nil
	}

	deliverer, found := p.deliverers[n.Channel]
	if !found {
		return fmt.Errorf("no deliverer for channel %q", n.Channel)
	}
	res := deliverer.Deliver(ctx, n)

	next := store.StatusDelivered
	if res.Outcome != delivery.Success {
		next, err = p.router.Route(ctx, n, msg.Attempt, res)
		if err != nil {
			return fmt.Errorf("route failed attempt: %w", err)
		}
	}

	if err := p.store.CompleteAttempt(ctx, attemptRecord(n, msg.Attempt, res), next); err != nil {
		return err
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
