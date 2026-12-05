package main

import (
	"strings"
	"testing"
)

func validWorkerEnv(t *testing.T) {
	t.Helper()
	t.Setenv("DATABASE_URL", "postgres://notif:notif@postgres:5432/notif")
	t.Setenv("KAFKA_BROKERS", "redpanda:9092")
	t.Setenv("WEBHOOK_SECRET", "dev-webhook-secret")
}

func TestLoadConfig_Defaults(t *testing.T) {
	validWorkerEnv(t)
	cfg, err := loadConfig()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.SMTPAddr != "" || cfg.PartitionConcurrency != 8 || len(cfg.RetryDelays) != 3 {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}
}

func TestLoadConfig_RejectsBadValues(t *testing.T) {
	cases := []struct{ key, value string }{
		{"RETRY_DELAYS", "-10s"},
		{"WORKER_PARTITION_CONCURRENCY", "0"},
		{"KAFKA_BROKERS", "redpanda:"},
		{"DATABASE_URL", "mysql://u:p@db/x"},
		{"SMTP_ADDR", "mailpit"},
		{"MAIL_FROM", "not an address"},
		{"METRICS_ADDR", "localhost"},
	}
	for _, c := range cases {
		t.Run(c.key+"="+c.value, func(t *testing.T) {
			validWorkerEnv(t)
			t.Setenv(c.key, c.value)
			if _, err := loadConfig(); err == nil || !strings.Contains(err.Error(), c.key) {
				t.Fatalf("want an error naming %s, got %v", c.key, err)
			}
		})
	}
}
