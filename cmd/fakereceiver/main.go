// Command fakereceiver is a webhook target with configurable latency and
// failures, used by tests, chaos runs and load tests. See internal/fakereceiver.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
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
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	cfg, addr, err := loadConfig()
	if err == nil {
		err = run(ctx, cfg, addr, logger)
	}
	if err != nil {
		logger.Error("fakereceiver stopped", "error", err)
		os.Exit(1)
	}
}

// loadConfig reads the environment: WEBHOOK_SECRET (required), LATENCY,
// FAIL_5XX_RATE, FAIL_4XX_RATE, TIMEOUT_RATE and HTTP_ADDR.
func loadConfig() (fakereceiver.Config, string, error) {
	secret, err := config.Required("WEBHOOK_SECRET")
	if err != nil {
		return fakereceiver.Config{}, "", err
	}
	cfg := fakereceiver.Config{Secret: []byte(secret)}
	if cfg.Latency, err = config.Duration("LATENCY", 0); err != nil {
		return fakereceiver.Config{}, "", err
	}
	if cfg.Latency < 0 {
		return fakereceiver.Config{}, "", fmt.Errorf("config: LATENCY=%s must not be negative", cfg.Latency)
	}
	for _, r := range []struct {
		key  string
		dest *float64
	}{{"FAIL_5XX_RATE", &cfg.Fail5xxRate}, {"FAIL_4XX_RATE", &cfg.Fail4xxRate}, {"TIMEOUT_RATE", &cfg.TimeoutRate}} {
		if *r.dest, err = config.Float(r.key, 0); err != nil {
			return fakereceiver.Config{}, "", err
		}
		// A rate is a fraction: 50 meant as "50%" would fail every request.
		if *r.dest < 0 || *r.dest > 1 {
			return fakereceiver.Config{}, "", fmt.Errorf("config: %s=%v must be between 0 and 1", r.key, *r.dest)
		}
	}
	addr, err := config.ListenAddr("HTTP_ADDR", ":8090")
	if err != nil {
		return fakereceiver.Config{}, "", err
	}
	return cfg, addr, nil
}

// run serves on addr until ctx is done, then shuts down gracefully.
func run(ctx context.Context, cfg fakereceiver.Config, addr string, logger *slog.Logger) error {
	ln, err := new(net.ListenConfig).Listen(ctx, "tcp", addr)
	if err != nil {
		return err
	}
	srv := &http.Server{Handler: fakereceiver.New(cfg), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()

	logger.Info("listening", "addr", ln.Addr().String(), "latency", cfg.Latency,
		"fail_5xx_rate", cfg.Fail5xxRate, "fail_4xx_rate", cfg.Fail4xxRate, "timeout_rate", cfg.TimeoutRate)
	if err := srv.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
