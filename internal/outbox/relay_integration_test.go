//go:build integration

package outbox_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kgo"

	"notification-service/internal/kafka"
	"notification-service/internal/message"
	"notification-service/internal/outbox"
	"notification-service/internal/testenv"
)

var discard = slog.New(slog.NewTextHandler(io.Discard, nil))

// recordingPublisher is a thread-safe fake that remembers every record and
// can be told to fail.
type recordingPublisher struct {
	mu      sync.Mutex
	records []outbox.Record
	err     error
}

func (p *recordingPublisher) Publish(_ context.Context, recs []outbox.Record) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.err != nil {
		return p.err
	}
	p.records = append(p.records, recs...)
	return nil
}

func (p *recordingPublisher) keys() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]string, len(p.records))
	for i, r := range p.records {
		out[i] = string(r.Key)
	}
	return out
}

func newPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	pool, err := pgxpool.New(context.Background(), testenv.Postgres(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

// enqueue inserts n notifications, each with one outbox row, and returns
// their ids in insertion order.
func enqueue(t *testing.T, pool *pgxpool.Pool, n int) []uuid.UUID {
	t.Helper()
	ctx := context.Background()
	ids := make([]uuid.UUID, n)
	for i := range n {
		id := uuid.New()
		ids[i] = id
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		_, err = tx.Exec(ctx, `INSERT INTO notifications (id, idempotency_key, request_hash, channel, recipient, payload, status)
			VALUES ($1, $2, 'h', 'webhook', 'https://x.test', '{}', 'accepted')`, id, id.String())
		if err != nil {
			t.Fatal(err)
		}
		err = outbox.Enqueue(ctx, tx, outbox.Entry{
			NotificationID: id,
			Topic:          kafka.TopicDispatch,
			Payload:        message.Message{NotificationID: id, Attempt: 1}.Encode(),
			Headers:        map[string]string{"traceparent": "tp-" + id.String()},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
	}
	return ids
}

func unpublished(t *testing.T, pool *pgxpool.Pool) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM outbox WHERE published_at IS NULL`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestPublishBatch_PublishesAndMarks(t *testing.T) {
	pool := newPool(t)
	ids := enqueue(t, pool, 3)
	pub := &recordingPublisher{}
	relay := outbox.NewRelay(pool, pub, 100, discard)

	n, err := relay.PublishBatch(context.Background())
	if err != nil || n != 3 {
		t.Fatalf("PublishBatch = %d, %v; want 3, nil", n, err)
	}
	for i, r := range pub.records {
		if string(r.Key) != ids[i].String() || r.Topic != kafka.TopicDispatch {
			t.Fatalf("record %d = key %s topic %s; want key %s in insertion order", i, r.Key, r.Topic, ids[i])
		}
		if r.Headers["traceparent"] != "tp-"+ids[i].String() {
			t.Fatalf("record %d headers = %v", i, r.Headers)
		}
		msg, err := message.Decode(r.Value)
		if err != nil || msg.NotificationID != ids[i] || msg.Attempt != 1 {
			t.Fatalf("record %d value = %s (%v)", i, r.Value, err)
		}
	}
	if unpublished(t, pool) != 0 {
		t.Fatal("rows left unpublished")
	}
	if n, _ := relay.PublishBatch(context.Background()); n != 0 {
		t.Fatalf("second batch published %d, want 0", n)
	}
}

func TestPublishBatch_RespectsBatchSize(t *testing.T) {
	pool := newPool(t)
	enqueue(t, pool, 5)
	relay := outbox.NewRelay(pool, &recordingPublisher{}, 2, discard)

	if n, _ := relay.PublishBatch(context.Background()); n != 2 {
		t.Fatalf("published %d, want 2", n)
	}
	if got := unpublished(t, pool); got != 3 {
		t.Fatalf("unpublished = %d, want 3", got)
	}
}

// Review Focus 4: the broker is unreachable.
func TestPublishBatch_PublisherError_LeavesRowsUnpublished(t *testing.T) {
	pool := newPool(t)
	enqueue(t, pool, 3)
	pub := &recordingPublisher{err: errors.New("broker unreachable")}
	relay := outbox.NewRelay(pool, pub, 100, discard)

	if _, err := relay.PublishBatch(context.Background()); err == nil {
		t.Fatal("want error from failing publisher")
	}
	if got := unpublished(t, pool); got != 3 {
		t.Fatalf("unpublished = %d after failed publish, want 3", got)
	}

	pub.err = nil // broker is back
	if n, err := relay.PublishBatch(context.Background()); err != nil || n != 3 {
		t.Fatalf("after recovery PublishBatch = %d, %v", n, err)
	}
	if unpublished(t, pool) != 0 {
		t.Fatal("rows left unpublished after recovery")
	}
}

// With Kafka unreachable, a batch must fail after the producer's delivery
// timeout instead of blocking forever, roll back (rows stay unpublished), and
// not leave a connection idle in a transaction that holds the row locks.
func TestPublishBatch_BrokerDown_TimesOutAndReleasesTransaction(t *testing.T) {
	pool := newPool(t)
	enqueue(t, pool, 3)

	const deliveryTimeout = 2 * time.Second
	producer, err := kafka.NewProducer([]string{"127.0.0.1:1"}, kgo.RecordDeliveryTimeout(deliveryTimeout))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(producer.Close)
	relay := outbox.NewRelay(pool, kafka.NewPublisher(producer), 10, discard)

	done := make(chan error, 1)
	start := time.Now()
	go func() {
		_, err := relay.PublishBatch(context.Background()) // no deadline: only the producer's timeout can end it
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("PublishBatch succeeded with no broker")
		}
		t.Logf("failed after %v: %v", time.Since(start).Round(100*time.Millisecond), err)
	case <-time.After(5 * deliveryTimeout):
		t.Fatalf("PublishBatch still blocked after %v with the broker down", 5*deliveryTimeout)
	}

	if n := unpublished(t, pool); n != 3 {
		t.Errorf("unpublished = %d, want 3 (the batch must roll back)", n)
	}
	var idle int
	if err := pool.QueryRow(context.Background(),
		`SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND state LIKE 'idle in transaction%'`).Scan(&idle); err != nil {
		t.Fatal(err)
	}
	if idle != 0 {
		t.Errorf("%d connections idle in transaction after the failed batch, want 0", idle)
	}
}

func TestPublishBatch_ConcurrentRelaysSkipLocked(t *testing.T) {
	pool := newPool(t)
	enqueue(t, pool, 200)
	pub := &recordingPublisher{}

	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			relay := outbox.NewRelay(pool, pub, 10, discard)
			for {
				n, err := relay.PublishBatch(context.Background())
				if err != nil {
					t.Error(err)
					return
				}
				if n == 0 {
					return
				}
			}
		}()
	}
	wg.Wait()

	keys := pub.keys()
	seen := map[string]bool{}
	for _, k := range keys {
		if seen[k] {
			t.Fatalf("row for %s published twice: SKIP LOCKED did not hold", k)
		}
		seen[k] = true
	}
	if len(seen) != 200 {
		t.Fatalf("published %d distinct rows, want 200", len(seen))
	}
}

func TestCleanup_DeletesOnlyOldPublished(t *testing.T) {
	pool := newPool(t)
	enqueue(t, pool, 3)
	ctx := context.Background()
	// Row 1: published long ago. Row 2: published just now. Row 3: unpublished.
	_, err := pool.Exec(ctx, `
		UPDATE outbox SET published_at = CASE id
			WHEN (SELECT min(id) FROM outbox) THEN now() - interval '2 days'
			WHEN (SELECT min(id) + 1 FROM outbox) THEN now()
		END`)
	if err != nil {
		t.Fatal(err)
	}

	deleted, err := outbox.NewRelay(pool, &recordingPublisher{}, 10, discard).Cleanup(ctx, 24*time.Hour)
	if err != nil || deleted != 1 {
		t.Fatalf("Cleanup = %d, %v; want 1", deleted, err)
	}
	var left int
	_ = pool.QueryRow(ctx, `SELECT count(*) FROM outbox`).Scan(&left)
	if left != 2 {
		t.Fatalf("rows left = %d, want 2", left)
	}
}

func TestRelay_PublishesToKafka(t *testing.T) {
	pool := newPool(t)
	brokers := testenv.Redpanda(t)
	ctx := context.Background()

	producer, err := kafka.NewClient(brokers)
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	if err := kafka.EnsureTopics(ctx, producer, kafka.DefaultTopics(3)); err != nil {
		t.Fatal(err)
	}
	ids := enqueue(t, pool, 1)

	relay := outbox.NewRelay(pool, kafka.NewPublisher(producer), 100, discard)
	if n, err := relay.PublishBatch(ctx); err != nil || n != 1 {
		t.Fatalf("PublishBatch = %d, %v", n, err)
	}

	consumer, err := kafka.NewClient(brokers,
		kgo.ConsumeTopics(kafka.TopicDispatch), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()
	fetchCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	fetches := consumer.PollFetches(fetchCtx)
	if errs := fetches.Errors(); len(errs) > 0 {
		t.Fatalf("fetch: %v", errs)
	}
	recs := fetches.Records()
	if len(recs) != 1 {
		t.Fatalf("got %d records, want 1", len(recs))
	}
	rec := recs[0]
	msg, err := message.Decode(rec.Value)
	if err != nil || msg != (message.Message{NotificationID: ids[0], Attempt: 1}) {
		t.Fatalf("value = %s (%v)", rec.Value, err)
	}
	headers := map[string]string{}
	for _, h := range rec.Headers {
		headers[h.Key] = string(h.Value)
	}
	if want := fmt.Sprintf("tp-%s", ids[0]); headers["traceparent"] != want || string(rec.Key) != ids[0].String() {
		t.Fatalf("key=%s headers=%v", rec.Key, headers)
	}
}

func TestOutboxCollector_ReportsLag(t *testing.T) {
	pool := newPool(t)
	enqueue(t, pool, 2)
	_, err := pool.Exec(context.Background(), `UPDATE outbox SET created_at = now() - interval '30 seconds'`)
	if err != nil {
		t.Fatal(err)
	}

	reg := prometheus.NewPedanticRegistry()
	reg.MustRegister(outbox.NewLagCollector(pool))
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]float64{}
	for _, f := range families {
		got[f.GetName()] = f.GetMetric()[0].GetGauge().GetValue()
	}
	if got["notif_outbox_unpublished"] != 2 {
		t.Fatalf("unpublished = %v, want 2 (all: %v)", got["notif_outbox_unpublished"], got)
	}
	if age := got["notif_outbox_oldest_unpublished_seconds"]; age < 29 || age > 120 {
		t.Fatalf("oldest age = %v, want ~30s", age)
	}
}
