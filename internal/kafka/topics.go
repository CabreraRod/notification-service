// Package kafka holds the Kafka topology (topic names, partition counts) and
// thin helpers around franz-go. Delivery logic lives in internal/dispatch.
package kafka

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	// TopicDispatch carries first attempts, written by the outbox relay.
	// Records are keyed by notification id, so one notification's messages
	// always land on the same partition.
	TopicDispatch = "notifications.dispatch"
	// TopicDLQ receives notifications that failed permanently or ran out of retries.
	TopicDLQ = "notifications.dlq"

	dispatchPartitions = 12
	retryPartitions    = 3
	dlqPartitions      = 1
)

// TopicSpec describes a topic to create.
type TopicSpec struct {
	Name       string
	Partitions int32
}

// RetryTopic returns the topic for retry tier n (1-based).
func RetryTopic(tier int) string { return "notifications.retry." + strconv.Itoa(tier) }

// DefaultTopics returns the full topology for the given number of retry tiers.
func DefaultTopics(retryTiers int) []TopicSpec {
	specs := []TopicSpec{{Name: TopicDispatch, Partitions: dispatchPartitions}}
	for tier := 1; tier <= retryTiers; tier++ {
		specs = append(specs, TopicSpec{Name: RetryTopic(tier), Partitions: retryPartitions})
	}
	return append(specs, TopicSpec{Name: TopicDLQ, Partitions: dlqPartitions})
}

// EnsureTopics creates any missing topics. Topics that already exist are left
// untouched, so every relay and worker instance can call it on startup.
// Replication factor 1 matches the single-broker local setup.
func EnsureTopics(ctx context.Context, cl *kgo.Client, specs []TopicSpec) error {
	adm := kadm.NewClient(cl)
	for _, s := range specs {
		resp, err := adm.CreateTopic(ctx, s.Partitions, 1, nil, s.Name)
		if err == nil {
			err = resp.Err
		}
		if err != nil && !errors.Is(err, kerr.TopicAlreadyExists) {
			return fmt.Errorf("ensure topic %s: %w", s.Name, err)
		}
	}
	return nil
}
