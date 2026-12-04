package dispatch

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"notification-service/internal/delivery"
	"notification-service/internal/kafka"
	"notification-service/internal/message"
	"notification-service/internal/outbox"
	"notification-service/internal/retry"
	"notification-service/internal/store"
	"notification-service/internal/telemetry"
)

// HeaderNotBefore carries the earliest time (Unix milliseconds) a retry-tier
// consumer may process the record.
const HeaderNotBefore = "not-before"

// KafkaRouter sends failed attempts to the next retry tier or the DLQ.
type KafkaRouter struct {
	pub    outbox.Publisher
	policy retry.Policy
	now    func() time.Time
}

// NewKafkaRouter returns a router publishing through pub.
func NewKafkaRouter(pub outbox.Publisher, policy retry.Policy, now func() time.Time) *KafkaRouter {
	if now == nil {
		now = time.Now
	}
	return &KafkaRouter{pub: pub, policy: policy, now: now}
}

// Route publishes the follow-up for a failed attempt and returns the status
// the notification moves to. It returns only after the broker acked, so the
// caller may then safely record the new status.
func (r *KafkaRouter) Route(ctx context.Context, n store.Notification, attempt int, res delivery.Result) (store.Status, error) {
	decision := r.policy.Next(attempt, res.Outcome, r.now())

	var (
		rec    outbox.Record
		status store.Status
	)
	switch decision.Kind {
	case retry.Retry:
		rec = outbox.Record{
			Topic: kafka.RetryTopic(decision.Tier),
			Value: message.Message{NotificationID: n.ID, Attempt: attempt + 1}.Encode(),
			Headers: map[string]string{
				HeaderNotBefore: strconv.FormatInt(decision.NotBefore.UnixMilli(), 10),
			},
		}
		status = store.StatusRetrying
	default:
		// The DLQ keeps the last attempt number plus why it died, so an
		// operator can inspect or replay it without joining against Postgres.
		reason := res.Outcome.ResultString()
		if res.Err != nil {
			reason = res.Err.Error()
		}
		rec = outbox.Record{
			Topic: kafka.TopicDLQ,
			Value: message.Message{NotificationID: n.ID, Attempt: attempt}.Encode(),
			Headers: map[string]string{
				"error":    reason,
				"result":   res.Outcome.ResultString(),
				"attempts": strconv.Itoa(attempt),
				"channel":  string(n.Channel),
			},
		}
		status = store.StatusDead
	}
	rec.Key = []byte(n.ID.String())
	// Carry the current trace into the retry/DLQ record.
	for k, v := range telemetry.InjectMap(ctx) {
		rec.Headers[k] = v
	}

	if err := r.pub.Publish(ctx, []outbox.Record{rec}); err != nil {
		return "", fmt.Errorf("publish to %s: %w", rec.Topic, err)
	}
	return status, nil
}
