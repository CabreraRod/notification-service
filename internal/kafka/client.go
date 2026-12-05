package kafka

import (
	"fmt"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// SplitBrokers parses a comma-separated KAFKA_BROKERS value.
func SplitBrokers(s string) []string {
	var out []string
	for _, b := range strings.Split(s, ",") {
		if b = strings.TrimSpace(b); b != "" {
			out = append(out, b)
		}
	}
	return out
}

// NewClient returns a franz-go client for brokers plus any extra options
// (producer or consumer-group settings).
func NewClient(brokers []string, opts ...kgo.Opt) (*kgo.Client, error) {
	cl, err := kgo.NewClient(append([]kgo.Opt{kgo.SeedBrokers(brokers...)}, opts...)...)
	if err != nil {
		return nil, fmt.Errorf("kafka client: %w", err)
	}
	return cl, nil
}

// NewProducer returns a client for producing, with the settings the no-loss
// argument depends on made explicit rather than left to library defaults:
//
//   - acks=all: the broker acknowledges a record only once every in-sync
//     replica has it. The relay marks an outbox row published, and the worker
//     changes a notification's status, only after that ack.
//   - Idempotent writes (franz-go's default, kept on): a produce retried after
//     a lost response is not written twice.
//   - A record delivery timeout (DefaultRecordDeliveryTimeout). franz-go's
//     default is none: with the broker unreachable, a produce never returns.
//     The relay publishes inside its outbox transaction, so that would hold a
//     Postgres connection idle in transaction, with the batch's row locks, for
//     as long as Kafka is down. With the timeout the produce fails, the
//     transaction rolls back and the next batch retries the rows.
//
// What "has it" means is the broker's business: with Redpanda's write caching
// on (as in the local compose stack), a replica acknowledges before its fsync.
// See the README's durability assumptions.
//
// Options in opts are applied after these, so they can override them.
func NewProducer(brokers []string, opts ...kgo.Opt) (*kgo.Client, error) {
	defaults := []kgo.Opt{
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.RecordDeliveryTimeout(DefaultRecordDeliveryTimeout),
	}
	return NewClient(brokers, append(defaults, opts...)...)
}

// DefaultRecordDeliveryTimeout is how long NewProducer's clients try to
// deliver a record before failing it.
const DefaultRecordDeliveryTimeout = 30 * time.Second
