//go:build integration

package testenv

import (
	"context"
	"testing"

	"github.com/testcontainers/testcontainers-go"
	tcredpanda "github.com/testcontainers/testcontainers-go/modules/redpanda"
)

// RedpandaImage is pinned so test runs are reproducible.
const RedpandaImage = "redpandadata/redpanda:v25.3.4"

// Redpanda starts a single-node Redpanda broker and returns its seed brokers.
func Redpanda(t testing.TB) []string {
	t.Helper()
	ctx := context.Background()

	ctr, err := tcredpanda.Run(ctx, RedpandaImage, tcredpanda.WithAutoCreateTopics())
	testcontainers.CleanupContainer(t, ctr)
	if err != nil {
		t.Fatalf("start redpanda: %v", err)
	}
	broker, err := ctr.KafkaSeedBroker(ctx)
	if err != nil {
		t.Fatalf("redpanda broker: %v", err)
	}
	return []string{broker}
}
