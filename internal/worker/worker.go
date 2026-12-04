// Package worker assembles the delivery worker: consumers, processor and
// channels. cmd/worker and the end-to-end tests both build it from here, so
// the tests run the same wiring as production.
package worker

import (
	"context"
	"log/slog"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"

	"notification-service/internal/delivery"
	"notification-service/internal/delivery/webhook"
	"notification-service/internal/dispatch"
	"notification-service/internal/kafka"
	"notification-service/internal/message"
	"notification-service/internal/retry"
	"notification-service/internal/store"
)

// Config is everything the worker needs.
type Config struct {
	Pool          *pgxpool.Pool
	Brokers       []string
	WebhookSecret []byte
	RetryDelays   []time.Duration
	WebhookClient *http.Client // nil means webhook.NewHTTPClient(webhook.DefaultTimeout)
}

// GroupDispatch is the consumer group reading first attempts.
const GroupDispatch = "notification-worker-dispatch"

// Run consumes until ctx is cancelled.
func Run(ctx context.Context, cfg Config, logger *slog.Logger) error {
	// One producer client: creates topics and publishes retry/DLQ messages.
	producer, err := kafka.NewClient(cfg.Brokers)
	if err != nil {
		return err
	}
	defer producer.Close()
	if err := kafka.EnsureTopics(ctx, producer, kafka.DefaultTopics(len(cfg.RetryDelays))); err != nil {
		return err
	}

	proc := dispatch.NewProcessor(
		store.New(cfg.Pool),
		map[store.Channel]delivery.Deliverer{
			store.ChannelWebhook: webhook.NewSender(cfg.WebhookSecret, cfg.WebhookClient, nil),
		},
		dispatch.NewKafkaRouter(kafka.NewPublisher(producer), retry.New(cfg.RetryDelays), nil),
		logger,
	)

	consumer, err := dispatch.NewConsumer(dispatch.ConsumerConfig{
		Brokers: cfg.Brokers,
		Group:   GroupDispatch,
		Topics:  []string{kafka.TopicDispatch},
	}, handler(proc, logger), logger)
	if err != nil {
		return err
	}
	logger.InfoContext(ctx, "worker consuming", "topics", []string{kafka.TopicDispatch})
	return consumer.Run(ctx)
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
		return proc.Handle(ctx, msg)
	}
}
