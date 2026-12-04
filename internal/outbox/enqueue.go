// Package outbox implements the transactional outbox: rows are written in the
// same database transaction as the business change (Enqueue) and published to
// Kafka afterwards by the relay.
package outbox

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// Entry is one message waiting to be published.
type Entry struct {
	NotificationID uuid.UUID
	Topic          string
	Payload        []byte            // JSON; becomes the Kafka record value
	Headers        map[string]string // becomes Kafka record headers (trace context)
}

// Enqueue inserts e inside tx. The caller owns the transaction: the outbox row
// commits or rolls back together with the change it describes.
func Enqueue(ctx context.Context, tx pgx.Tx, e Entry) error {
	headers := e.Headers
	if headers == nil {
		headers = map[string]string{}
	}
	_, err := tx.Exec(ctx,
		`INSERT INTO outbox (notification_id, topic, payload, headers) VALUES ($1, $2, $3, $4)`,
		e.NotificationID, e.Topic, e.Payload, headers)
	if err != nil {
		return fmt.Errorf("outbox enqueue: %w", err)
	}
	return nil
}
