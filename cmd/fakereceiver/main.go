// Command fakereceiver is a webhook target with configurable latency and
// failures, used by tests, chaos runs and load tests. See internal/fakereceiver.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"notification-service/internal/config"
	"notification-service/internal/fakereceiver"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil)).With("service", "fakereceiver")
	if err := run(logger); err != nil {
		logger.Error("fakereceiver stopped", "error", err)
		os.Exit(1)
	}
}

func run(logger *slog.Logger) error {
	secret, err := config.Required("WEBHOOK_SECRET")
	if err != nil {
		return err
	}
	cfg := fakereceiver.Config{Secret: []byte(secret)}
	if cfg.Latency, err = config.Duration("LATENCY", 0); err != nil {
		return err
	}
	if cfg.Fail5xxRate, err = config.Float("FAIL_5XX_RATE", 0); err != nil {
		return err
	}
	if cfg.Fail4xxRate, err = config.Float("FAIL_4XX_RATE", 0); err != nil {
		return err
	}
	if cfg.TimeoutRate, err = config.Float("TIMEOUT_RATE", 0); err != nil {
		return err
	}
	addr := config.String("HTTP_ADDR", ":8090")

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	srv := &http.Server{Addr: addr, Handler: fakereceiver.New(cfg), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()

	logger.Info("listening", "addr", addr, "latency", cfg.Latency,
		"fail_5xx_rate", cfg.Fail5xxRate, "fail_4xx_rate", cfg.Fail4xxRate, "timeout_rate", cfg.TimeoutRate)
	if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
