// Package retry decides what happens after a failed delivery attempt.
//
// Retries go through tiered Kafka topics rather than in-process sleeps:
// attempt n failing with a retryable error moves the notification to tier n,
// whose topic is read by a consumer that waits until the message's not-before
// time. With delays [10s, 1m, 10m] a notification gets 4 attempts in total.
package retry

import (
	"math/rand/v2"
	"time"

	"notification-service/internal/delivery"
)

// DefaultJitter spreads retries by ±20% so that many notifications failing
// together (a receiver outage) don't all come back at the same instant.
const DefaultJitter = 0.2

// DecisionKind is what to do with a failed attempt.
type DecisionKind int

const (
	// Retry publishes to retry tier Decision.Tier, not before Decision.NotBefore.
	Retry DecisionKind = iota
	// DeadLetter publishes to the DLQ; the notification is dead.
	DeadLetter
)

// Decision is the outcome of Policy.Next.
type Decision struct {
	Kind      DecisionKind
	Tier      int // 1-based; set when Kind == Retry
	NotBefore time.Time
}

// Policy holds one delay per retry tier.
type Policy struct {
	Delays []time.Duration
	Jitter float64        // fraction, e.g. 0.2 for ±20%
	Rand   func() float64 // returns [0,1); injectable for tests
}

// New returns a Policy with DefaultJitter and a real random source.
func New(delays []time.Duration) Policy {
	return Policy{Delays: delays, Jitter: DefaultJitter, Rand: rand.Float64}
}

// MaxAttempts is the first attempt plus one per retry tier.
func (p Policy) MaxAttempts() int { return 1 + len(p.Delays) }

// Next decides what follows attempt number failedAttempt (1-based) failing
// with outcome.
func (p Policy) Next(failedAttempt int, outcome delivery.Outcome, now time.Time) Decision {
	if outcome == delivery.Permanent || failedAttempt > len(p.Delays) {
		return Decision{Kind: DeadLetter}
	}
	tier := failedAttempt
	return Decision{Kind: Retry, Tier: tier, NotBefore: now.Add(p.jittered(p.Delays[tier-1]))}
}

// jittered scales d by a random factor in [1-Jitter, 1+Jitter].
func (p Policy) jittered(d time.Duration) time.Duration {
	if p.Jitter == 0 || p.Rand == nil {
		return d
	}
	factor := 1 + p.Jitter*(2*p.Rand()-1)
	return time.Duration(float64(d) * factor)
}
