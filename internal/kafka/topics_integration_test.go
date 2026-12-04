//go:build integration

package kafka_test

import (
	"context"
	"testing"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"notification-service/internal/kafka"
	"notification-service/internal/testenv"
)

func TestEnsureTopics_CreatesAndIsIdempotent(t *testing.T) {
	brokers := testenv.Redpanda(t)
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx := context.Background()
	specs := kafka.DefaultTopics(3)

	for i := range 2 { // second call must succeed on existing topics
		if err := kafka.EnsureTopics(ctx, cl, specs); err != nil {
			t.Fatalf("call %d: %v", i+1, err)
		}
	}

	details, err := kadm.NewClient(cl).ListTopics(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range specs {
		d, ok := details[s.Name]
		if !ok {
			t.Errorf("topic %s missing", s.Name)
			continue
		}
		if got := int32(len(d.Partitions)); got != s.Partitions {
			t.Errorf("topic %s has %d partitions, want %d", s.Name, got, s.Partitions)
		}
	}
}
