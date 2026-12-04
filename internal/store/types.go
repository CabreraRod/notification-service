// Package store is the Postgres access layer for notifications and their
// delivery attempts. SQL is hand-written and kept next to the code using it.
package store

import (
	"encoding/json"
	"errors"
	"time"

	"github.com/google/uuid"
)

// Status is the lifecycle state of a notification:
// accepted → delivering → delivered, or → retrying → delivering … → dead.
type Status string

const (
	StatusAccepted   Status = "accepted"
	StatusDelivering Status = "delivering"
	StatusRetrying   Status = "retrying"
	StatusDelivered  Status = "delivered"
	StatusDead       Status = "dead"
)

// Channel is how a notification is delivered.
type Channel string

const (
	ChannelWebhook Channel = "webhook"
	ChannelEmail   Channel = "email"
)

var (
	// ErrNotFound means no notification has the requested id.
	ErrNotFound = errors.New("notification not found")
	// ErrIdempotencyConflict means the idempotency key was already used with
	// a different request body.
	ErrIdempotencyConflict = errors.New("idempotency key reused with a different request")
)

// Notification is a row of the notifications table.
type Notification struct {
	ID             uuid.UUID
	IdempotencyKey string
	RequestHash    string
	Channel        Channel
	Recipient      string
	Payload        json.RawMessage
	Status         Status
	AttemptCount   int
	CreatedAt      time.Time
	UpdatedAt      time.Time
}

// Attempt is a row of the delivery_attempts table.
type Attempt struct {
	Attempt    int
	Result     string
	HTTPStatus *int
	Error      *string
	DurationMS int
	CreatedAt  time.Time
}

// NewNotification is the input to Store.Create.
type NewNotification struct {
	IdempotencyKey string
	RequestHash    string
	Channel        Channel
	Recipient      string
	Payload        json.RawMessage
	TraceHeaders   map[string]string // stored on the outbox row, see internal/telemetry
}
