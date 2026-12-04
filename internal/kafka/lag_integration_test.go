//go:build integration

package kafka_test

import (
	"context"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"notification-service/internal/kafka"
	"notification-service/internal/testenv"
)

func TestUpdateLag_ReportsUncommittedRecords(t *testing.T) {
	brokers := testenv.Redpanda(t)
	ctx := context.Background()
	cl, err := kafka.NewClient(brokers)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	if err := kafka.EnsureTopics(ctx, cl, []kafka.TopicSpec{{Name: "lag-topic", Partitions: 1}}); err != nil {
		t.Fatal(err)
	}
	for range 5 {
		if err := cl.ProduceSync(ctx, &kgo.Record{Topic: "lag-topic", Value: []byte("x")}).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
	// The group has processed the first 2 records.
	offsets := kadm.Offsets{}
	offsets.Add(kadm.Offset{Topic: "lag-topic", Partition: 0, At: 2, LeaderEpoch: -1})
	if _, err := kadm.NewClient(cl).CommitOffsets(ctx, "lag-group", offsets); err != nil {
		t.Fatal(err)
	}

	gauge := prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "lag"}, []string{"group", "topic", "partition"})
	if err := kafka.UpdateLag(ctx, kadm.NewClient(cl), []string{"lag-group"}, gauge); err != nil {
		t.Fatal(err)
	}
	if got := testutil.ToFloat64(gauge.WithLabelValues("lag-group", "lag-topic", "0")); got != 3 {
		t.Fatalf("lag = %v, want 3", got)
	}
}
