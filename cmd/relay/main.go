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

// relayConfig is everything the relay reads from the environment.
type relayConfig struct {
	DSN             string
	Brokers         []string
	BatchSize       int
	PollInterval    time.Duration
	Retention       time.Duration
	CleanupInterval time.Duration
	RetryDelays     []time.Duration // only their number matters here: one topic per tier
	MetricsAddr     string
}

// loadConfig reads and checks the environment. Any bad value stops startup
// with an error that names the variable.
func loadConfig() (relayConfig, error) {
	var (
		c   relayConfig
		err error
	)
	if c.DSN, err = config.PostgresURL("DATABASE_URL"); err != nil {
		return c, err
	}
	if c.Brokers, err = config.HostPorts("KAFKA_BROKERS"); err != nil {
		return c, err
	}
	if c.BatchSize, err = config.PositiveInt("RELAY_BATCH_SIZE", 500); err != nil {
		return c, err
	}
	if c.PollInterval, err = config.PositiveDuration("RELAY_POLL_INTERVAL", 100*time.Millisecond); err != nil {
		return c, err
	}
	if c.Retention, err = config.PositiveDuration("OUTBOX_RETENTION", 24*time.Hour); err != nil {
		return c, err
	}
	if c.CleanupInterval, err = config.PositiveDuration("OUTBOX_CLEANUP_INTERVAL", time.Minute); err != nil {
		return c, err
	}
	if c.RetryDelays, err = config.PositiveDurations("RETRY_DELAYS", defaultRetryDelays); err != nil {
		return c, err
	}
	if c.MetricsAddr, err = config.ListenAddr("METRICS_ADDR", ":9101"); err != nil {
		return c, err
	}
	return c, nil
}

func run(logger *slog.Logger) error {
	cfg, err := loadConfig()
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go telemetry.ServeMetrics(ctx, cfg.MetricsAddr, logger)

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

	pool, err := pgxpool.New(ctx, cfg.DSN)
	if err != nil {
		return fmt.Errorf("connect postgres: %w", err)
	}
	defer pool.Close()

	producer, err := kafka.NewProducer(cfg.Brokers)
	if err != nil {
		return err
	}
	defer producer.Close()
	if err := kafka.EnsureTopics(ctx, producer, kafka.DefaultTopics(len(cfg.RetryDelays))); err != nil {
		return err
	}

	prometheus.MustRegister(outbox.NewLagCollector(pool))
	relay := outbox.NewRelay(pool, kafka.NewPublisher(producer), cfg.BatchSize, logger)
	go relay.RunCleanup(ctx, cfg.CleanupInterval, cfg.Retention)

	logger.Info("relaying", "batch_size", cfg.BatchSize, "poll_interval", cfg.PollInterval.String())
	return relay.Run(ctx, cfg.PollInterval)
}
