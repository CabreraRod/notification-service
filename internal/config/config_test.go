package config

import (
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestDurations_ParsesList(t *testing.T) {
	t.Setenv("RETRY_DELAYS", "10s,1m,10m")

	got, err := Durations("RETRY_DELAYS", nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := []time.Duration{10 * time.Second, time.Minute, 10 * time.Minute}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestDurations_Default(t *testing.T) {
	def := []time.Duration{time.Second}

	got, err := Durations("CONFIG_TEST_UNSET_DURATIONS", def)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !reflect.DeepEqual(got, def) {
		t.Fatalf("got %v, want default %v", got, def)
	}
}

func TestDurations_Invalid(t *testing.T) {
	t.Setenv("RETRY_DELAYS", "10s,banana")

	_, err := Durations("RETRY_DELAYS", nil)
	if err == nil || !strings.Contains(err.Error(), "RETRY_DELAYS") {
		t.Fatalf("want error naming RETRY_DELAYS, got %v", err)
	}
}

func TestDuration_ParsesAndDefaults(t *testing.T) {
	t.Setenv("POLL", "250ms")

	got, err := Duration("POLL", time.Second)
	if err != nil || got != 250*time.Millisecond {
		t.Fatalf("got %v, %v; want 250ms", got, err)
	}
	got, err = Duration("CONFIG_TEST_UNSET_DURATION", time.Second)
	if err != nil || got != time.Second {
		t.Fatalf("got %v, %v; want default 1s", got, err)
	}
}

func TestRequired_Missing(t *testing.T) {
	_, err := Required("CONFIG_TEST_MISSING_KEY")
	if err == nil || !strings.Contains(err.Error(), "CONFIG_TEST_MISSING_KEY") {
		t.Fatalf("want error naming the key, got %v", err)
	}
}

func TestRequired_Empty(t *testing.T) {
	t.Setenv("CONFIG_TEST_EMPTY", "")

	if _, err := Required("CONFIG_TEST_EMPTY"); err == nil {
		t.Fatal("want error for empty value")
	}
}

func TestInt_Invalid(t *testing.T) {
	t.Setenv("BATCH", "five")

	_, err := Int("BATCH", 1)
	if err == nil || !strings.Contains(err.Error(), "BATCH") {
		t.Fatalf("want error naming BATCH, got %v", err)
	}
}

func TestString_Default(t *testing.T) {
	if got := String("CONFIG_TEST_UNSET_STRING", ":8080"); got != ":8080" {
		t.Fatalf("got %q", got)
	}
}

func TestFloat_ParsesDefaultsAndRejects(t *testing.T) {
	t.Setenv("RATE", "0.25")
	if got, err := Float("RATE", 0); err != nil || got != 0.25 {
		t.Fatalf("got %v, %v", got, err)
	}
	if got, err := Float("CONFIG_TEST_UNSET_FLOAT", 0.5); err != nil || got != 0.5 {
		t.Fatalf("default: got %v, %v", got, err)
	}
	t.Setenv("RATE", "lots")
	if _, err := Float("RATE", 0); err == nil || !strings.Contains(err.Error(), "RATE") {
		t.Fatalf("want error naming RATE, got %v", err)
	}
}
