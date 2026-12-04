package retry

import (
	"testing"
	"time"

	"notification-service/internal/delivery"
)

var now = time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)

func policy(r float64) Policy {
	return Policy{
		Delays: []time.Duration{10 * time.Second, time.Minute, 10 * time.Minute},
		Jitter: 0.2,
		Rand:   func() float64 { return r },
	}
}

func TestNext_Permanent_DeadLetters(t *testing.T) {
	d := policy(0.5).Next(1, delivery.Permanent, now)
	if d.Kind != DeadLetter {
		t.Fatalf("decision = %+v, want DeadLetter", d)
	}
}

func TestNext_TierProgression(t *testing.T) {
	p := policy(0.5) // no jitter offset
	want := []struct {
		tier  int
		delay time.Duration
	}{{1, 10 * time.Second}, {2, time.Minute}, {3, 10 * time.Minute}}

	for i, w := range want {
		failed := i + 1
		d := p.Next(failed, delivery.Retryable, now)
		if d.Kind != Retry || d.Tier != w.tier || !d.NotBefore.Equal(now.Add(w.delay)) {
			t.Fatalf("after attempt %d: %+v, want tier %d at +%v", failed, d, w.tier, w.delay)
		}
	}
	if d := p.Next(4, delivery.Retryable, now); d.Kind != DeadLetter {
		t.Fatalf("after attempt 4: %+v, want DeadLetter (out of tiers)", d)
	}
}

func TestNext_JitterBounds(t *testing.T) {
	cases := map[float64]time.Duration{0: 8 * time.Second, 0.5: 10 * time.Second, 1: 12 * time.Second}
	for r, want := range cases {
		d := policy(r).Next(1, delivery.Retryable, now)
		if got := d.NotBefore.Sub(now); got != want {
			t.Errorf("Rand=%v: delay %v, want %v", r, got, want)
		}
	}
}

func TestNext_NoDelays_AlwaysDeadLetters(t *testing.T) {
	p := Policy{}
	if d := p.Next(1, delivery.Retryable, now); d.Kind != DeadLetter {
		t.Fatalf("decision = %+v", d)
	}
}

func TestMaxAttempts_DefaultIsFour(t *testing.T) {
	if got := policy(0).MaxAttempts(); got != 4 {
		t.Fatalf("MaxAttempts = %d, want 4", got)
	}
}

func TestNew_DefaultsRandAndJitter(t *testing.T) {
	p := New([]time.Duration{time.Second})
	for range 100 {
		got := p.Next(1, delivery.Retryable, now).NotBefore.Sub(now)
		if got < 800*time.Millisecond || got > 1200*time.Millisecond {
			t.Fatalf("delay %v outside ±20%% of 1s", got)
		}
	}
}
