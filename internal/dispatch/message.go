// Package dispatch holds the worker side of delivery: the Kafka message
// format, the idempotent processor and the consumers.
package dispatch

import (
	"encoding/json"
	"fmt"

	"github.com/google/uuid"
)

// TopicDispatch receives first-attempt messages from the outbox relay.
const TopicDispatch = "notifications.dispatch"

// Message is the Kafka record value on the dispatch, retry and DLQ topics.
// Attempt is the attempt number this message asks the worker to make; the
// worker's compare-and-set on attempt_count uses it to drop stale duplicates.
type Message struct {
	NotificationID uuid.UUID `json:"notification_id"`
	Attempt        int       `json:"attempt"`
}

// Encode returns the JSON encoding of m.
func (m Message) Encode() []byte {
	b, _ := json.Marshal(m) // cannot fail: fixed struct of uuid + int
	return b
}

// Decode parses a record value and rejects messages that cannot be processed.
func Decode(b []byte) (Message, error) {
	var m Message
	if err := json.Unmarshal(b, &m); err != nil {
		return Message{}, fmt.Errorf("decode dispatch message: %w", err)
	}
	if m.NotificationID == uuid.Nil || m.Attempt < 1 {
		return Message{}, fmt.Errorf("decode dispatch message: invalid %s", b)
	}
	return m, nil
}
