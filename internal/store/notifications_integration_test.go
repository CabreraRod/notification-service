//go:build integration

package store_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"notification-service/internal/kafka"
	"notification-service/internal/message"
	"notification-service/internal/store"
	"notification-service/internal/testenv"
)

func newStore(t *testing.T) (*store.Store, *pgxpool.Pool) {
	t.Helper()
	pool, err := pgxpool.New(context.Background(), testenv.Postgres(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return store.New(pool), pool
}

func webhookInput(key, hash string) store.NewNotification {
	return store.NewNotification{
		IdempotencyKey: key,
		RequestHash:    hash,
		Channel:        store.ChannelWebhook,
		Recipient:      "https://example.test/hook",
		Payload:        json.RawMessage(`{"hello":"world"}`),
		TraceHeaders:   map[string]string{"traceparent": "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"},
	}
}

func count(t *testing.T, pool *pgxpool.Pool, table string) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), "select count(*) from "+table).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestCreate_InsertsNotificationAndOutboxRow(t *testing.T) {
	st, pool := newStore(t)
	in := webhookInput("k1", "h1")

	n, created, err := st.Create(context.Background(), in)
	if err != nil {
		t.Fatal(err)
	}
	if !created || n.Status != store.StatusAccepted || n.AttemptCount != 0 || n.ID == uuid.Nil {
		t.Fatalf("unexpected result: created=%v n=%+v", created, n)
	}

	var (
		topic       string
		payload     []byte
		headers     map[string]string
		publishedAt *string
	)
	err = pool.QueryRow(context.Background(),
		`select topic, payload, headers, published_at::text from outbox where notification_id = $1`, n.ID).
		Scan(&topic, &payload, &headers, &publishedAt)
	if err != nil {
		t.Fatal(err)
	}
	if topic != kafka.TopicDispatch || publishedAt != nil {
		t.Fatalf("topic=%q published_at=%v", topic, publishedAt)
	}
	msg, err := message.Decode(payload)
	if err != nil {
		t.Fatal(err)
	}
	if msg != (message.Message{NotificationID: n.ID, Attempt: 1}) {
		t.Fatalf("outbox payload = %+v", msg)
	}
	if headers["traceparent"] != in.TraceHeaders["traceparent"] {
		t.Fatalf("headers = %v", headers)
	}
	if count(t, pool, "outbox") != 1 {
		t.Fatal("want exactly one outbox row")
	}
}

func TestCreate_SameKeySameHash_ReturnsOriginal(t *testing.T) {
	st, pool := newStore(t)
	first, _, err := st.Create(context.Background(), webhookInput("k1", "h1"))
	if err != nil {
		t.Fatal(err)
	}

	again, created, err := st.Create(context.Background(), webhookInput("k1", "h1"))
	if err != nil {
		t.Fatal(err)
	}
	if created || again.ID != first.ID {
		t.Fatalf("replay: created=%v id=%s, want existing %s", created, again.ID, first.ID)
	}
	if count(t, pool, "notifications") != 1 || count(t, pool, "outbox") != 1 {
		t.Fatal("replay must not write rows")
	}
}

func TestCreate_SameKeyDifferentHash_Conflict(t *testing.T) {
	st, pool := newStore(t)
	if _, _, err := st.Create(context.Background(), webhookInput("k1", "h1")); err != nil {
		t.Fatal(err)
	}

	_, _, err := st.Create(context.Background(), webhookInput("k1", "h2"))
	if !errors.Is(err, store.ErrIdempotencyConflict) {
		t.Fatalf("want ErrIdempotencyConflict, got %v", err)
	}
	if count(t, pool, "notifications") != 1 || count(t, pool, "outbox") != 1 {
		t.Fatal("conflict must not write rows")
	}
}

// Review Focus 1: two requests with the same key in flight at the same time.
func TestCreate_ConcurrentSameKey(t *testing.T) {
	st, pool := newStore(t)
	const workers = 20

	var (
		wg      sync.WaitGroup
		start   = make(chan struct{})
		ids     = make([]uuid.UUID, workers)
		created = make([]bool, workers)
		errs    = make([]error, workers)
	)
	for i := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			n, c, err := st.Create(context.Background(), webhookInput("same-key", "h1"))
			ids[i], created[i], errs[i] = n.ID, c, err
		}()
	}
	close(start)
	wg.Wait()

	createdCount := 0
	for i := range workers {
		if errs[i] != nil {
			t.Fatalf("worker %d: %v", i, errs[i])
		}
		if ids[i] != ids[0] {
			t.Fatalf("worker %d got id %s, worker 0 got %s", i, ids[i], ids[0])
		}
		if created[i] {
			createdCount++
		}
	}
	if createdCount != 1 {
		t.Fatalf("created=true for %d requests, want exactly 1", createdCount)
	}
	if count(t, pool, "notifications") != 1 || count(t, pool, "outbox") != 1 {
		t.Fatal("want exactly one notification and one outbox row")
	}
}

func TestGet_NotFound(t *testing.T) {
	st, _ := newStore(t)
	_, _, err := st.Get(context.Background(), uuid.New())
	if !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("want ErrNotFound, got %v", err)
	}
}

func TestGet_ReturnsAttemptsOrdered(t *testing.T) {
	st, pool := newStore(t)
	n, _, err := st.Create(context.Background(), webhookInput("k1", "h1"))
	if err != nil {
		t.Fatal(err)
	}
	_, err = pool.Exec(context.Background(), `
		insert into delivery_attempts (notification_id, attempt, result, http_status, error, duration_ms) values
		($1, 2, 'success', 200, null, 12),
		($1, 1, 'retryable_error', 503, 'HTTP 503', 30)`, n.ID)
	if err != nil {
		t.Fatal(err)
	}

	got, attempts, err := st.Get(context.Background(), n.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.ID != n.ID || string(got.Payload) != `{"hello": "world"}` {
		t.Fatalf("notification = %+v payload=%s", got, got.Payload)
	}
	if len(attempts) != 2 || attempts[0].Attempt != 1 || attempts[1].Attempt != 2 {
		t.Fatalf("attempts = %+v", attempts)
	}
	if attempts[0].HTTPStatus == nil || *attempts[0].HTTPStatus != 503 || attempts[0].Error == nil {
		t.Fatalf("attempt 1 = %+v", attempts[0])
	}
	if attempts[1].Error != nil || attempts[1].DurationMS != 12 {
		t.Fatalf("attempt 2 = %+v", attempts[1])
	}
}
