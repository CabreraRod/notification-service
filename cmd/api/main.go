// Command api serves the notification HTTP API.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"notification-service/internal/api"
	"notification-service/internal/config"
	"notification-service/internal/store"
	"notification-service/internal/telemetry"
)

func main() {
	healthcheck := flag.Bool("healthcheck", false, "GET /healthz on the local server and exit 0 if healthy (for Docker)")
	flag.Parse()

	if *healthcheck {
		// Only the address matters here: the probe runs inside the container
		// next to a server that already validated its own config.
		os.Exit(probe(config.String("HTTP_ADDR", ":8080")))
	}

	logger := telemetry.NewLogger("api")
	if err := run(logger); err != nil {
		logger.Error("api stopped", "error", err)
		os.Exit(1)
	}
}

// apiConfig is everything the API reads from the environment.
type apiConfig struct {
	Addr   string
	DSN    string
	APIKey string
}

// loadConfig reads and checks the environment. Any bad value stops startup
// with an error that names the variable.
func loadConfig() (apiConfig, error) {
	var (
		c   apiConfig
		err error
	)
	if c.Addr, err = config.ListenAddr("HTTP_ADDR", ":8080"); err != nil {
		return c, err
	}
	if c.DSN, err = config.PostgresURL("DATABASE_URL"); err != nil {
		return c, err
	}
	if c.APIKey, err = config.Required("API_KEY"); err != nil {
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

	shutdownTracing, err := telemetry.SetupTracing(ctx, "api")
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

	srv := &http.Server{
		Addr:              cfg.Addr,
		Handler:           api.NewServer(store.New(pool), cfg.APIKey, logger),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Info("listening", "addr", cfg.Addr)
		errCh <- srv.ListenAndServe()
	}()

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
	}

	// Stop accepting connections and let in-flight requests finish.
	logger.Info("shutting down")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		return fmt.Errorf("shutdown: %w", err)
	}
	if err := <-errCh; !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

// probe is the container healthcheck: the runtime image has no shell or curl.
func probe(addr string) int {
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		return 1
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://127.0.0.1:"+port+"/healthz", nil)
	if err != nil {
		return 1
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 1
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return 1
	}
	return 0
}
