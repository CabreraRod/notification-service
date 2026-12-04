// Package delivery defines what a channel (webhook, email) must do and how
// the outcome of one delivery attempt is reported.
package delivery

import (
	"context"
	"time"

	"notification-service/internal/store"
)

// Outcome classifies one delivery attempt. The worker's retry policy acts on
// it: Retryable goes to the next retry tier, Permanent goes to the DLQ.
type Outcome int

const (
	Success Outcome = iota
	Retryable
	Permanent
)

// ResultString is the value stored in delivery_attempts.result.
func (o Outcome) ResultString() string {
	switch o {
	case Success:
		return "success"
	case Retryable:
		return "retryable_error"
	default:
		return "permanent_error"
	}
}

func (o Outcome) String() string { return o.ResultString() }

// Result describes one delivery attempt.
type Result struct {
	Outcome    Outcome
	HTTPStatus int // 0 when there was no HTTP response
	Err        error
	Duration   time.Duration
}

// Deliverer sends one notification over one channel. It never panics on
// receiver misbehaviour; every failure is reported through Result.
type Deliverer interface {
	Deliver(ctx context.Context, n store.Notification) Result
}
