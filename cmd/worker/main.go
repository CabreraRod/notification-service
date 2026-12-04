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
	"notification-service/internal/kafka"
	"notification-service/internal/worker"
)

var defaultRetryDelays = []time.Duration{10 * time.Second, time.Minute, 10 * time.Minute}

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil)).With("service", "worker")
	if err := run(logger); err != nil {
		logger.Error("worker stopped", "error", err)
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
	secret, err := config.Required("WEBHOOK_SECRET")
	if err != nil {
		return err
	}
	retryDelays, err := config.Durations("RETRY_DELAYS", defaultRetryDelays)
	if err != nil {
		return err
	}
	smtpAddr := config.String("SMTP_ADDR", "")
	if smtpAddr == "" {
		logger.Warn("SMTP_ADDR is not set: the email channel is disabled")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return fmt.Errorf("connect postgres: %w", err)
	}
	defer pool.Close()

	return worker.Run(ctx, worker.Config{
		Pool:          pool,
		Brokers:       kafka.SplitBrokers(brokers),
		WebhookSecret: []byte(secret),
		RetryDelays:   retryDelays,
		SMTPAddr:      smtpAddr,
		MailFrom:      config.String("MAIL_FROM", "noreply@notification-service.local"),
	}, logger)
}
