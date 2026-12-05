package main

import (
	"strings"
	"testing"
	"time"
)

func validRelayEnv(t *testing.T) {
	t.Helper()
	t.Setenv("DATABASE_URL", "postgres://notif:notif@postgres:5432/notif")
	t.Setenv("KAFKA_BROKERS", "redpanda:9092")
}

func TestLoadConfig_Defaults(t *testing.T) {
	validRelayEnv(t)
	cfg, err := loadConfig()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.BatchSize != 500 || cfg.PollInterval != 100*time.Millisecond || len(cfg.RetryDelays) != 3 {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}
}

// Each of these used to start (a busy loop, a panic in time.NewTicker, a
// relay that never publishes, a bad LIMIT on every poll). Now startup fails
// and names the variable.
func TestLoadConfig_RejectsBadValues(t *testing.T) {
	cases := []struct{ key, value string }{
		{"RELAY_BATCH_SIZE", "0"},
		{"RELAY_BATCH_SIZE", "-1"},
		{"RELAY_POLL_INTERVAL", "0s"},
		{"OUTBOX_RETENTION", "-1h"},
		{"OUTBOX_CLEANUP_INTERVAL", "0"},
		{"RETRY_DELAYS", "10s,0s"},
		{"KAFKA_BROKERS", "redpanda"},
		{"DATABASE_URL", "localhost:5432"},
		{"METRICS_ADDR", "9101"},
	}
	for _, c := range cases {
		t.Run(c.key+"="+c.value, func(t *testing.T) {
			validRelayEnv(t)
			t.Setenv(c.key, c.value)
			if _, err := loadConfig(); err == nil || !strings.Contains(err.Error(), c.key) {
				t.Fatalf("want an error naming %s, got %v", c.key, err)
			}
		})
	}
}
