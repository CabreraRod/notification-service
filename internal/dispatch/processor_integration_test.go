//go:build integration

package dispatch_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"notification-service/internal/delivery"
	"notification-service/internal/dispatch"
	"notification-service/internal/kafka"
	"notification-service/internal/message"
	"notification-service/internal/outbox"
	"notification-service/internal/retry"
	"notification-service/internal/store"
	"notification-service/internal/testenv"
)

// scriptedDeliverer returns the next scripted outcome on each call.
type scriptedDeliverer struct {
	mu       sync.Mutex
	outcomes []delivery.Outcome
	calls    int
}

func (d *scriptedDeliverer) Deliver(context.Context, store.Notification) delivery.Result {
	d.mu.Lock()
	defer d.mu.Unlock()
	o := d.outcomes[min(d.calls, len(d.outcomes)-1)]
	d.calls++
	res := delivery.Result{Outcome: o, HTTPStatus: 200}
	if o != delivery.Success {
		res.HTTPStatus, res.Err = 503, errors.New("HTTP 503")
	}
	return res
}

type recordingPublisher struct {
	mu      sync.Mutex
	records []outbox.Record
}

func (p *recordingPublisher) Publish(_ context.Context, recs []outbox.Record) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.records = append(p.records, recs...)
	return nil
}

func (p *recordingPublisher) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.records)
}

// flakyStore fails CompleteAttempt once when armed, simulating a crash
// between publishing the retry message and recording the status.
type flakyStore struct {
	*store.Store
	failNextComplete bool
}

func (f *flakyStore) CompleteAttempt(ctx context.Context, rec store.AttemptRecord, next store.Status) (bool, error) {
	if f.failNextComplete {
		f.failNextComplete = false
		return false, errors.New("simulated crash before complete")
	}
	return f.Store.CompleteAttempt(ctx, rec, next)
}

type fixture struct {
	pool      *pgxpool.Pool
	store     *store.Store
	flaky     *flakyStore
	deliverer *scriptedDeliverer
	pub       *recordingPublisher
	proc      *dispatch.Processor
	id        uuid.UUID
}

func newFixture(t *testing.T, outcomes ...delivery.Outcome) *fixture {
	t.Helper()
	pool, err := pgxpool.New(context.Background(), testenv.Postgres(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	st := store.New(pool)
	n, _, err := st.Create(context.Background(), store.NewNotification{
		IdempotencyKey: uuid.NewString(), RequestHash: "h", Channel: store.ChannelWebhook,
		Recipient: "https://x.test/h", Payload: json.RawMessage(`{}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	f := &fixture{pool: pool, store: st, flaky: &flakyStore{Store: st},
		deliverer: &scriptedDeliverer{outcomes: outcomes}, pub: &recordingPublisher{}, id: n.ID}
	router := dispatch.NewKafkaRouter(f.pub, retry.New([]time.Duration{time.Second, time.Second, time.Second}), nil)
	f.proc = dispatch.NewProcessor(f.flaky,
		map[store.Channel]delivery.Deliverer{store.ChannelWebhook: f.deliverer}, router, discard)
	return f
}

func (f *fixture) handle(t *testing.T, attempt int) error {
	t.Helper()
	return f.proc.Handle(context.Background(), message.Message{NotificationID: f.id, Attempt: attempt})
}

func (f *fixture) state(t *testing.T) (store.Status, []store.Attempt) {
	t.Helper()
	n, attempts, err := f.store.Get(context.Background(), f.id)
	if err != nil {
		t.Fatal(err)
	}
	return n.Status, attempts
}

func TestDuplicateDispatchWhileRetrying_NoSecondChain(t *testing.T) {
	f := newFixture(t, delivery.Retryable)

	if err := f.handle(t, 1); err != nil {
		t.Fatal(err)
	}
	if status, _ := f.state(t); status != store.StatusRetrying || f.pub.count() != 1 {
		t.Fatalf("after attempt 1: status %s, published %d", status, f.pub.count())
	}

	// The relay republished the original dispatch message (attempt 1).
	if err := f.handle(t, 1); err != nil {
		t.Fatal(err)
	}
	if f.deliverer.calls != 1 {
		t.Fatalf("duplicate triggered a delivery: %d calls", f.deliverer.calls)
	}
	if f.pub.count() != 1 {
		t.Fatalf("duplicate started a second retry chain: %d published", f.pub.count())
	}
}

// Review Focus 3: the worker died after the claim, before recording a result.
func TestCrashAfterClaim_RedeliveryCompletes(t *testing.T) {
	f := newFixture(t, delivery.Success)
	if _, ok, err := f.store.ClaimAttempt(context.Background(), f.id, 1); err != nil || !ok {
		t.Fatalf("claim: %v %v", ok, err)
	}
	// ...crash. Kafka redelivers the uncommitted message.

	if err := f.handle(t, 1); err != nil {
		t.Fatal(err)
	}
	status, attempts := f.state(t)
	if status != store.StatusDelivered {
		t.Fatalf("status = %s, want delivered (not stuck in delivering)", status)
	}
	if len(attempts) != 1 || attempts[0].Attempt != 1 || attempts[0].Result != "success" {
		t.Fatalf("attempts = %+v", attempts)
	}
}

func TestCrashAfterRetryPublish_BeforeComplete(t *testing.T) {
	f := newFixture(t, delivery.Retryable, delivery.Retryable, delivery.Success)
	f.flaky.failNextComplete = true

	// Attempt 1 fails, the retry message is published, then we "crash".
	if err := f.handle(t, 1); err == nil {
		t.Fatal("want error from the simulated crash")
	}
	// Redelivery of attempt 1: re-runs it and publishes a second retry message.
	if err := f.handle(t, 1); err != nil {
		t.Fatal(err)
	}
	if f.pub.count() != 2 {
		t.Fatalf("published %d retry messages, want 2 (one per run of attempt 1)", f.pub.count())
	}
	for _, rec := range f.pub.records {
		if rec.Topic != kafka.RetryTopic(1) {
			t.Fatalf("published to %s", rec.Topic)
		}
	}

	// Both copies of the attempt-2 message arrive. Only the first one runs.
	if err := f.handle(t, 2); err != nil {
		t.Fatal(err)
	}
	callsAfterFirst := f.deliverer.calls
	if err := f.handle(t, 2); err != nil {
		t.Fatal(err)
	}
	if f.deliverer.calls != callsAfterFirst {
		t.Fatal("second copy of the attempt-2 message delivered again")
	}
	// Scripted outcomes: attempt 1 fails twice (original + re-run), attempt 2 succeeds.
	status, attempts := f.state(t)
	if status != store.StatusDelivered || len(attempts) != 2 ||
		attempts[0].Attempt != 1 || attempts[1].Attempt != 2 || attempts[1].Result != "success" {
		t.Fatalf("status %s, attempts %+v", status, attempts)
	}
}
