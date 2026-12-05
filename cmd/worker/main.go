// Command worker consumes dispatch messages from Kafka and delivers them.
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

	"notification-service/internal/config"
	"notification-service/internal/dispatch"
	"notification-service/internal/telemetry"
	"notification-service/internal/worker"
)

var defaultRetryDelays = []time.Duration{10 * time.Second, time.Minute, 10 * time.Minute}

func main() {
	logger := telemetry.NewLogger("worker")
	if err := run(logger); err != nil {
		logger.Error("worker stopped", "error", err)
		os.Exit(1)
	}
}

// workerConfig is everything the worker reads from the environment.
type workerConfig struct {
	DSN                  string
	Brokers              []string
	WebhookSecret        string
	RetryDelays          []time.Duration
	PartitionConcurrency int
	SMTPAddr             string // empty: email channel disabled
	MailFrom             string
	MetricsAddr          string
}

// loadConfig reads and checks the environment. Any bad value stops startup
// with an error that names the variable.
func loadConfig() (workerConfig, error) {
	var (
		c   workerConfig
		err error
	)
	if c.DSN, err = config.PostgresURL("DATABASE_URL"); err != nil {
		return c, err
	}
	if c.Brokers, err = config.HostPorts("KAFKA_BROKERS"); err != nil {
		return c, err
	}
	if c.WebhookSecret, err = config.Required("WEBHOOK_SECRET"); err != nil {
		return c, err
	}
	if c.RetryDelays, err = config.PositiveDurations("RETRY_DELAYS", defaultRetryDelays); err != nil {
		return c, err
	}
	if c.PartitionConcurrency, err = config.PositiveInt("WORKER_PARTITION_CONCURRENCY", dispatch.DefaultPartitionConcurrency); err != nil {
		return c, err
	}
	if c.SMTPAddr, err = config.HostPort("SMTP_ADDR", ""); err != nil {
		return c, err
	}
	if c.MailFrom, err = config.EmailAddress("MAIL_FROM", "noreply@notification-service.local"); err != nil {
		return c, err
	}
	if c.MetricsAddr, err = config.ListenAddr("METRICS_ADDR", ":9102"); err != nil {
		return c, err
	}
	return c, nil
}

func run(logger *slog.Logger) error {
	cfg, err := loadConfig()
	if err != nil {
		return err
	}
	if cfg.SMTPAddr == "" {
		logger.Warn("SMTP_ADDR is not set: the email channel is disabled and email notifications will be dead-lettered")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go telemetry.ServeMetrics(ctx, cfg.MetricsAddr, logger)

	shutdownTracing, err := telemetry.SetupTracing(ctx, "worker")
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

	return worker.Run(ctx, worker.Config{
		Pool:                 pool,
		Brokers:              cfg.Brokers,
		WebhookSecret:        []byte(cfg.WebhookSecret),
		RetryDelays:          cfg.RetryDelays,
		SMTPAddr:             cfg.SMTPAddr,
		MailFrom:             cfg.MailFrom,
		PartitionConcurrency: cfg.PartitionConcurrency,
	}, logger)
}
