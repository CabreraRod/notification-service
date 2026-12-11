package main

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"
)

func validEnv(t *testing.T) {
	t.Helper()
	t.Setenv("WEBHOOK_SECRET", "s3cret")
}

func TestLoadConfig_Defaults(t *testing.T) {
	validEnv(t)
	cfg, addr, err := loadConfig()
	if err != nil {
		t.Fatal(err)
	}
	if string(cfg.Secret) != "s3cret" || cfg.Latency != 0 || cfg.Fail5xxRate != 0 ||
		cfg.Fail4xxRate != 0 || cfg.TimeoutRate != 0 || addr != ":8090" {
		t.Fatalf("unexpected defaults: %+v, addr %q", cfg, addr)
	}
}

func TestLoadConfig_ReadsEverything(t *testing.T) {
	validEnv(t)
	t.Setenv("LATENCY", "250ms")
	t.Setenv("FAIL_5XX_RATE", "0.2")
	t.Setenv("FAIL_4XX_RATE", "0.05")
	t.Setenv("TIMEOUT_RATE", "1")
	t.Setenv("HTTP_ADDR", "127.0.0.1:9000")
	cfg, addr, err := loadConfig()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Latency != 250*time.Millisecond || cfg.Fail5xxRate != 0.2 || cfg.Fail4xxRate != 0.05 ||
		cfg.TimeoutRate != 1 || addr != "127.0.0.1:9000" {
		t.Fatalf("got %+v, addr %q", cfg, addr)
	}
}

// Each of these would start a receiver that does something other than what
// was meant (fails every request, never answers, listens nowhere). Startup
// fails instead and names the variable.
func TestLoadConfig_RejectsBadValues(t *testing.T) {
	cases := []struct{ key, value string }{
		{"WEBHOOK_SECRET", ""},
		{"LATENCY", "fast"},
		{"LATENCY", "-1s"},
		{"FAIL_5XX_RATE", "half"},
		{"FAIL_5XX_RATE", "50"},
		{"FAIL_4XX_RATE", "-0.1"},
		{"TIMEOUT_RATE", "1.5"},
		{"HTTP_ADDR", "8090"},
		{"HTTP_ADDR", ":0"},
	}
	for _, c := range cases {
		t.Run(c.key+"="+c.value, func(t *testing.T) {
			validEnv(t)
			t.Setenv(c.key, c.value)
			if _, _, err := loadConfig(); err == nil || !strings.Contains(err.Error(), c.key) {
				t.Fatalf("want an error naming %s, got %v", c.key, err)
			}
		})
	}
}

// lines is an io.Writer that hands each written line to a channel.
type lines chan string

func (l lines) Write(p []byte) (int, error) { l <- string(p); return len(p), nil }

func TestRun_ServesUntilCancelled(t *testing.T) {
	validEnv(t)
	cfg, _, err := loadConfig()
	if err != nil {
		t.Fatal(err)
	}
	logs := make(lines, 10)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- run(ctx, cfg, "127.0.0.1:0", slog.New(slog.NewJSONHandler(logs, nil))) }()

	// The "listening" line says which port it got.
	var addr string
	select {
	case line := <-logs:
		var entry struct{ Msg, Addr string }
		if err := json.Unmarshal([]byte(line), &entry); err != nil || entry.Msg != "listening" {
			t.Fatalf("first log line: %s", line)
		}
		addr = entry.Addr
	case err := <-done:
		t.Fatalf("run returned before listening: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("no listening line")
	}

	resp, err := http.Get("http://" + addr + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("/healthz: %d", resp.StatusCode)
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("run after cancel: %v, want nil (a clean shutdown)", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("run did not stop after cancel")
	}
}

func TestRun_FailsWhenThePortIsTaken(t *testing.T) {
	validEnv(t)
	cfg, _, _ := loadConfig()
	logs := make(lines, 10)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	first := make(chan error, 1)
	go func() { first <- run(ctx, cfg, "127.0.0.1:0", slog.New(slog.NewJSONHandler(logs, nil))) }()
	var entry struct{ Addr string }
	_ = json.Unmarshal([]byte(<-logs), &entry)

	if err := run(context.Background(), cfg, entry.Addr, slog.New(slog.NewJSONHandler(io.Discard, nil))); err == nil {
		t.Fatal("a second receiver on the same port started")
	}
}
