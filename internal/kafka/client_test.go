package kafka

import (
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// The no-loss argument depends on these producer settings, so they are set
// explicitly instead of relying on franz-go's defaults.
func TestNewProducer_DurabilitySettings(t *testing.T) {
	cl, err := NewProducer([]string{"localhost:1"}) // never dialled: NewClient connects lazily
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()

	if got, want := cl.OptValue(kgo.RequiredAcks), kgo.AllISRAcks(); got != want {
		t.Errorf("RequiredAcks = %v, want acks=all (%v)", got, want)
	}
	if disabled, _ := cl.OptValue(kgo.DisableIdempotentWrite).(bool); disabled {
		t.Error("idempotent writes are disabled; want them on")
	}
}

// Without a delivery timeout, a produce to an unreachable broker never
// returns, and the relay holds its outbox transaction (and a Postgres
// connection, idle in transaction) for as long as Kafka is down.
func TestNewProducer_RecordDeliveryTimeout(t *testing.T) {
	cl, err := NewProducer([]string{"localhost:1"})
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	if got := cl.OptValue(kgo.RecordDeliveryTimeout); got != 30*time.Second {
		t.Errorf("RecordDeliveryTimeout = %v, want 30s", got)
	}

	short, err := NewProducer([]string{"localhost:1"}, kgo.RecordDeliveryTimeout(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	defer short.Close()
	if got := short.OptValue(kgo.RecordDeliveryTimeout); got != time.Second {
		t.Errorf("overridden RecordDeliveryTimeout = %v, want 1s", got)
	}
}

// Extra options still apply, after the defaults.
func TestNewProducer_ExtraOptions(t *testing.T) {
	cl, err := NewProducer([]string{"localhost:1"}, kgo.ClientID("test-producer"))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	if got := cl.OptValue(kgo.ClientID); got != "test-producer" {
		t.Errorf("ClientID = %v, want test-producer", got)
	}
}
