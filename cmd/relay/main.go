// Command relay publishes transactional-outbox rows to Kafka.
// Several instances can run at once (rows are claimed with SKIP LOCKED).
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"notification-service/internal/config"
	"notification-service/internal/kafka"
	"notification-service/internal/outbox"
	"notification-service/internal/telemetry"
)

var defaultRetryDelays = []time.Duration{10 * time.Second, time.Minute, 10 * time.Minute}

func main() {
	logger := telemetry.NewLogger("relay")
	if err := run(logger); err != nil {
		logger.Error("relay stopped", "error", err)
		os.Exit(1)
	}
}

func run(logger *slog.Logger) error {
	dsn, err := config.Required("DATABASE_URL")
	if err != nil {
		return err
	}
	brokers, err := config.Required("KAFKA_BROKERS")
	if err != nil {
		return err
	}
	batchSize, err := config.Int("RELAY_BATCH_SIZE", 500)
	if err != nil {
		return err
	}
	pollInterval, err := config.Duration("RELAY_POLL_INTERVAL", 100*time.Millisecond)
	if err != nil {
		return err
	}
	retention, err := config.Duration("OUTBOX_RETENTION", 24*time.Hour)
	if err != nil {
		return err
	}
	cleanupInterval, err := config.Duration("OUTBOX_CLEANUP_INTERVAL", time.Minute)
	if err != nil {
		return err
	}
	retryDelays, err := config.Durations("RETRY_DELAYS", defaultRetryDelays)
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go telemetry.ServeMetrics(ctx, config.String("METRICS_ADDR", ":9101"), logger)

	shutdownTracing, err := telemetry.SetupTracing(ctx, "relay")
	if err != nil {
		return err
	}
	defer func() {
		// Flush buffered spans; ctx is already cancelled at this point.
		flushCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = shutdownTracing(flushCtx)
	}()

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return fmt.Errorf("connect postgres: %w", err)
	}
	defer pool.Close()

	producer, err := kafka.NewProducer(kafka.SplitBrokers(brokers))
	if err != nil {
		return err
	}
	defer producer.Close()
	if err := kafka.EnsureTopics(ctx, producer, kafka.DefaultTopics(len(retryDelays))); err != nil {
		return err
	}

	prometheus.MustRegister(outbox.NewLagCollector(pool))
	relay := outbox.NewRelay(pool, kafka.NewPublisher(producer), batchSize, logger)
	go relay.RunCleanup(ctx, cleanupInterval, retention)

	logger.Info("relaying", "batch_size", batchSize, "poll_interval", pollInterval.String())
	return relay.Run(ctx, pollInterval)
}
