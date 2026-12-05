// Package worker assembles the delivery worker: consumers, processor and
// channels. cmd/worker and the end-to-end tests both build it from here, so
// the tests run the same wiring as production.
package worker

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"notification-service/internal/delivery"
	"notification-service/internal/delivery/email"
	"notification-service/internal/delivery/webhook"
	"notification-service/internal/dispatch"
	"notification-service/internal/kafka"
	"notification-service/internal/message"
	"notification-service/internal/retry"
	"notification-service/internal/store"
	"notification-service/internal/telemetry"
)

// Config is everything the worker needs.
type Config struct {
	Pool          *pgxpool.Pool
	Brokers       []string
	WebhookSecret []byte
	RetryDelays   []time.Duration
	WebhookClient *http.Client // nil means webhook.NewHTTPClient(webhook.DefaultTimeout)
	SMTPAddr      string       // "host:port"; empty disables the email channel
	MailFrom      string

	// PartitionConcurrency is how many records of one partition each consumer
	// handles at once; 0 means dispatch.DefaultPartitionConcurrency.
	PartitionConcurrency int
}

// GroupDispatch is the consumer group reading first attempts.
const GroupDispatch = "notification-worker-dispatch"

// Run consumes until ctx is cancelled.
func Run(ctx context.Context, cfg Config, logger *slog.Logger) error {
	// One producer client: creates topics and publishes retry/DLQ messages.
	producer, err := kafka.NewProducer(cfg.Brokers)
	if err != nil {
		return err
	}
	defer producer.Close()
	if err := kafka.EnsureTopics(ctx, producer, kafka.DefaultTopics(len(cfg.RetryDelays))); err != nil {
		return err
	}

	deliverers := map[store.Channel]delivery.Deliverer{
		store.ChannelWebhook: webhook.NewSender(cfg.WebhookSecret, cfg.WebhookClient, nil),
	}
	if cfg.SMTPAddr != "" {
		deliverers[store.ChannelEmail] = email.NewSender(cfg.SMTPAddr, cfg.MailFrom, 0)
	}

	proc := dispatch.NewProcessor(
		store.New(cfg.Pool),
		deliverers,
		dispatch.NewKafkaRouter(kafka.NewPublisher(producer), retry.New(cfg.RetryDelays), nil),
		logger,
	)

	// One consumer group per topic. A retry tier waits on not-before for its
	// whole delay (up to minutes); separate groups mean that wait never holds
	// up first attempts or a faster tier.
	configs := []dispatch.ConsumerConfig{{Group: GroupDispatch, Topics: []string{kafka.TopicDispatch}}}
	for tier := 1; tier <= len(cfg.RetryDelays); tier++ {
		configs = append(configs, dispatch.ConsumerConfig{
			Group:        fmt.Sprintf("notification-worker-retry-%d", tier),
			Topics:       []string{kafka.RetryTopic(tier)},
			BeforeHandle: waitUntilDue,
		})
	}

	groups := make([]string, 0, len(configs))
	for _, c := range configs {
		groups = append(groups, c.Group)
	}
	go kafka.RunLagPoller(ctx, kadm.NewClient(producer), groups, telemetry.ConsumerLag, 15*time.Second, logger)

	consumers := make([]*dispatch.Consumer, 0, len(configs))
	for _, c := range configs {
		c.Brokers = cfg.Brokers
		c.PartitionConcurrency = cfg.PartitionConcurrency
		consumer, err := dispatch.NewConsumer(c, handler(proc, logger), logger)
		if err != nil {
			return err
		}
		consumers = append(consumers, consumer)
	}

	// Run all consumers; if one fails, stop the others and report it.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	errs := make(chan error, len(consumers))
	for _, consumer := range consumers {
		go func() { errs <- consumer.Run(ctx) }()
	}
	logger.InfoContext(ctx, "worker consuming", "consumer_groups", len(consumers))

	var firstErr error
	for range consumers {
		if err := <-errs; err != nil && firstErr == nil {
			firstErr = err
			cancel()
		}
	}
	return firstErr
}

func waitUntilDue(ctx context.Context, rec *kgo.Record, pause, resume func()) error {
	return dispatch.WaitUntilDue(ctx, rec, time.Now, pause, resume, dispatch.SleepContext)
}

// handler decodes a record and hands it to the processor.
func handler(proc *dispatch.Processor, logger *slog.Logger) dispatch.HandleFunc {
	return func(ctx context.Context, rec *kgo.Record) error {
		msg, err := message.Decode(rec.Value)
		if err != nil {
			// A record we can never parse would block its partition forever if
			// we returned an error. Log it loudly and move on.
			logger.ErrorContext(ctx, "dropping undecodable record",
				"topic", rec.Topic, "partition", rec.Partition, "offset", rec.Offset, "error", err)
			return nil
		}
		// Continue the trace carried in the record headers (API → relay → here).
		return proc.Handle(telemetry.ExtractRecord(ctx, rec), msg)
	}
}
