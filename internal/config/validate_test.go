package config

import (
	"strings"
	"testing"
	"time"
)

// wantErr fails unless err is non-nil and mentions every fragment.
func wantErr(t *testing.T, err error, fragments ...string) {
	t.Helper()
	if err == nil {
		t.Fatalf("want an error mentioning %q, got nil", fragments)
	}
	for _, f := range fragments {
		if !strings.Contains(err.Error(), f) {
			t.Fatalf("error %q does not mention %q", err, f)
		}
	}
}

func TestPositiveInt(t *testing.T) {
	if n, err := PositiveInt("CONFIG_TEST_UNSET", 500); err != nil || n != 500 {
		t.Fatalf("default: got %d, %v", n, err)
	}
	t.Setenv("BATCH", "20")
	if n, err := PositiveInt("BATCH", 500); err != nil || n != 20 {
		t.Fatalf("got %d, %v", n, err)
	}
	for _, v := range []string{"0", "-3"} {
		t.Setenv("BATCH", v)
		_, err := PositiveInt("BATCH", 500)
		wantErr(t, err, "BATCH", "at least 1")
	}
	t.Setenv("BATCH", "lots")
	_, err := PositiveInt("BATCH", 500)
	wantErr(t, err, "BATCH", "not an integer")
}

func TestPositiveDuration(t *testing.T) {
	if d, err := PositiveDuration("CONFIG_TEST_UNSET", time.Second); err != nil || d != time.Second {
		t.Fatalf("default: got %v, %v", d, err)
	}
	for _, v := range []string{"0s", "0", "-1s"} {
		t.Setenv("POLL", v)
		_, err := PositiveDuration("POLL", time.Second)
		wantErr(t, err, "POLL", "greater than 0")
	}
}

func TestPositiveDurations(t *testing.T) {
	t.Setenv("RETRY_DELAYS", "10s,1m")
	if got, err := PositiveDurations("RETRY_DELAYS", nil); err != nil || len(got) != 2 {
		t.Fatalf("got %v, %v", got, err)
	}
	t.Setenv("RETRY_DELAYS", "10s,0s,1m")
	_, err := PositiveDurations("RETRY_DELAYS", nil)
	wantErr(t, err, "RETRY_DELAYS", "greater than 0")

	t.Setenv("RETRY_DELAYS", "10s,-5s")
	_, err = PositiveDurations("RETRY_DELAYS", nil)
	wantErr(t, err, "RETRY_DELAYS", "greater than 0")

	// An empty default is a programming error, but it still must not pass.
	_, err = PositiveDurations("CONFIG_TEST_UNSET", nil)
	wantErr(t, err, "CONFIG_TEST_UNSET", "at least one")
}

func TestPostgresURL(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://notif:s3cret@postgres:5432/notif?sslmode=disable")
	if _, err := PostgresURL("DATABASE_URL"); err != nil {
		t.Fatalf("valid URL rejected: %v", err)
	}
	t.Setenv("DATABASE_URL", "postgresql://u@db/x")
	if _, err := PostgresURL("DATABASE_URL"); err != nil {
		t.Fatalf("postgresql:// rejected: %v", err)
	}

	bad := []string{
		"mysql://notif:s3cret@db/notif",     // wrong scheme
		"postgres:///notif?password=s3cret", // no host
		"notif:s3cret@postgres:5432",        // not a URL
		"://s3cret",
	}
	for _, v := range bad {
		t.Setenv("DATABASE_URL", v)
		_, err := PostgresURL("DATABASE_URL")
		wantErr(t, err, "DATABASE_URL")
		// The value holds a password: the error must not echo it.
		if strings.Contains(err.Error(), "s3cret") {
			t.Fatalf("error leaks the password: %v", err)
		}
	}

	t.Setenv("DATABASE_URL", "")
	_, err := PostgresURL("DATABASE_URL")
	wantErr(t, err, "DATABASE_URL", "required")
}

func TestHostPorts(t *testing.T) {
	t.Setenv("KAFKA_BROKERS", "redpanda:9092, localhost:19092")
	got, err := HostPorts("KAFKA_BROKERS")
	if err != nil || len(got) != 2 || got[1] != "localhost:19092" {
		t.Fatalf("got %v, %v", got, err)
	}
	for _, v := range []string{"redpanda", "redpanda:", ":9092", "redpanda:http", "redpanda:70000", " , "} {
		t.Setenv("KAFKA_BROKERS", v)
		_, err := HostPorts("KAFKA_BROKERS")
		wantErr(t, err, "KAFKA_BROKERS")
	}
	t.Setenv("KAFKA_BROKERS", "")
	_, err = HostPorts("KAFKA_BROKERS")
	wantErr(t, err, "KAFKA_BROKERS", "required")
}

func TestHostPort_Optional(t *testing.T) {
	if got, err := HostPort("CONFIG_TEST_UNSET", ""); err != nil || got != "" {
		t.Fatalf("unset with empty default: got %q, %v", got, err)
	}
	t.Setenv("SMTP_ADDR", "mailpit:1025")
	if got, err := HostPort("SMTP_ADDR", ""); err != nil || got != "mailpit:1025" {
		t.Fatalf("got %q, %v", got, err)
	}
	for _, v := range []string{"mailpit", ":1025", "mailpit:0"} {
		t.Setenv("SMTP_ADDR", v)
		_, err := HostPort("SMTP_ADDR", "")
		wantErr(t, err, "SMTP_ADDR")
	}
}

func TestListenAddr(t *testing.T) {
	for _, v := range []string{":8080", "0.0.0.0:9101", "localhost:80"} {
		t.Setenv("HTTP_ADDR", v)
		if got, err := ListenAddr("HTTP_ADDR", ":1"); err != nil || got != v {
			t.Fatalf("%q: got %q, %v", v, got, err)
		}
	}
	for _, v := range []string{"8080", ":http", ":-1", "localhost"} {
		t.Setenv("HTTP_ADDR", v)
		_, err := ListenAddr("HTTP_ADDR", ":1")
		wantErr(t, err, "HTTP_ADDR")
	}
}

func TestEmailAddress(t *testing.T) {
	if got, err := EmailAddress("CONFIG_TEST_UNSET", "noreply@x.local"); err != nil || got != "noreply@x.local" {
		t.Fatalf("default: got %q, %v", got, err)
	}
	t.Setenv("MAIL_FROM", "not an address")
	_, err := EmailAddress("MAIL_FROM", "noreply@x.local")
	wantErr(t, err, "MAIL_FROM")
}
