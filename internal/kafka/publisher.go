package kafka

import (
	"context"
	"fmt"

	"github.com/twmb/franz-go/pkg/kgo"

	"notification-service/internal/outbox"
)

// Publisher produces outbox records with franz-go and waits for the acks.
type Publisher struct {
	cl *kgo.Client
}

// NewPublisher wraps cl. The client's default acks setting is all ISR acks
// (acks=all), which is what makes "acked" mean "durable".
func NewPublisher(cl *kgo.Client) *Publisher { return &Publisher{cl: cl} }

// Publish produces recs and blocks until every one is acknowledged.
// It returns the first error; callers treat any error as "none published".
func (p *Publisher) Publish(ctx context.Context, recs []outbox.Record) error {
	krecs := make([]*kgo.Record, len(recs))
	for i, r := range recs {
		krecs[i] = &kgo.Record{Topic: r.Topic, Key: r.Key, Value: r.Value}
		for k, v := range r.Headers {
			krecs[i].Headers = append(krecs[i].Headers, kgo.RecordHeader{Key: k, Value: []byte(v)})
		}
	}
	if err := p.cl.ProduceSync(ctx, krecs...).FirstErr(); err != nil {
		return fmt.Errorf("produce: %w", err)
	}
	return nil
}
