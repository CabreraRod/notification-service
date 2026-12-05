//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"notification-service/internal/store"
)

func createAccepted(t *testing.T, st *store.Store) store.Notification {
	t.Helper()
	n, _, err := st.Create(context.Background(), webhookInput(uuid.NewString(), "h"))
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func setState(t *testing.T, pool *pgxpool.Pool, id uuid.UUID, status store.Status, attempts int) {
	t.Helper()
	_, err := pool.Exec(context.Background(),
		`UPDATE notifications SET status = $2, attempt_count = $3 WHERE id = $1`, id, status, attempts)
	if err != nil {
		t.Fatal(err)
	}
}

func state(t *testing.T, pool *pgxpool.Pool, id uuid.UUID) (store.Status, int) {
	t.Helper()
	var (
		s store.Status
		n int
	)
	err := pool.QueryRow(context.Background(),
		`SELECT status, attempt_count FROM notifications WHERE id = $1`, id).Scan(&s, &n)
	if err != nil {
		t.Fatal(err)
	}
	return s, n
}

func TestClaimAttempt_FirstAttempt(t *testing.T) {
	st, pool := newStore(t)
	n := createAccepted(t, st)

	got, ok, err := st.ClaimAttempt(context.Background(), n.ID, 1)
	if err != nil || !ok {
		t.Fatalf("ClaimAttempt = ok %v, err %v", ok, err)
	}
	if got.ID != n.ID || got.Status != store.StatusDelivering || got.AttemptCount != 1 || got.Recipient != n.Recipient {
		t.Fatalf("claimed = %+v", got)
	}
	if s, c := state(t, pool, n.ID); s != store.StatusDelivering || c != 1 {
		t.Fatalf("db state = %s/%d", s, c)
	}
}

func TestClaimAttempt_DuplicateAfterDelivered_Skips(t *testing.T) {
	st, pool := newStore(t)
	n := createAccepted(t, st)
	setState(t, pool, n.ID, store.StatusDelivered, 1)

	if _, ok, err := st.ClaimAttempt(context.Background(), n.ID, 1); err != nil || ok {
		t.Fatalf("ClaimAttempt on delivered = ok %v, err %v; want skip", ok, err)
	}
	if s, c := state(t, pool, n.ID); s != store.StatusDelivered || c != 1 {
		t.Fatalf("skip changed state to %s/%d", s, c)
	}
}

func TestClaimAttempt_DeadSkips(t *testing.T) {
	st, pool := newStore(t)
	n := createAccepted(t, st)
	setState(t, pool, n.ID, store.StatusDead, 4)

	if _, ok, _ := st.ClaimAttempt(context.Background(), n.ID, 4); ok {
		t.Fatal("dead notification was claimed")
	}
}

func TestClaimAttempt_StaleAttemptNumber_Skips(t *testing.T) {
	st, pool := newStore(t)
	n := createAccepted(t, st)
	// Attempt 2 failed and a retry for attempt 3 is queued. A late duplicate
	// of the attempt-2 message must not start another attempt 2.
	setState(t, pool, n.ID, store.StatusRetrying, 2)

	if _, ok, _ := st.ClaimAttempt(context.Background(), n.ID, 2); ok {
		t.Fatal("stale attempt 2 was claimed")
	}
	if _, ok, _ := st.ClaimAttempt(context.Background(), n.ID, 1); ok {
		t.Fatal("stale attempt 1 was claimed")
	}
	if _, ok, err := st.ClaimAttempt(context.Background(), n.ID, 3); err != nil || !ok {
		t.Fatalf("expected attempt 3 claim: ok %v err %v", ok, err)
	}
}

func TestClaimAttempt_ReclaimAfterCrash(t *testing.T) {
	st, pool := newStore(t)
	n := createAccepted(t, st)
	// A worker claimed attempt 1 and died before recording the result.
	setState(t, pool, n.ID, store.StatusDelivering, 1)

	if _, ok, err := st.ClaimAttempt(context.Background(), n.ID, 1); err != nil || !ok {
		t.Fatalf("re-claim after crash = ok %v err %v", ok, err)
	}
	if s, c := state(t, pool, n.ID); s != store.StatusDelivering || c != 1 {
		t.Fatalf("db state = %s/%d", s, c)
	}
}

func TestClaimAttempt_UnknownID_Skips(t *testing.T) {
	st, _ := newStore(t)
	if _, ok, err := st.ClaimAttempt(context.Background(), uuid.New(), 1); err != nil || ok {
		t.Fatalf("unknown id = ok %v err %v; want skip without error", ok, err)
	}
}

func TestCompleteAttempt_WritesRowAndStatus(t *testing.T) {
	st, pool := newStore(t)
	n := createAccepted(t, st)
	if _, ok, _ := st.ClaimAttempt(context.Background(), n.ID, 1); !ok {
		t.Fatal("claim failed")
	}
	code, msg := 503, "HTTP 503"
	rec := store.AttemptRecord{
		NotificationID: n.ID, Attempt: 1, Result: "retryable_error",
		HTTPStatus: &code, Error: &msg, Duration: 42 * time.Millisecond,
	}

	applied, err := st.CompleteAttempt(context.Background(), rec, store.StatusRetrying)
	if err != nil {
		t.Fatal(err)
	}
	if !applied {
		t.Fatal("applied = false for the attempt that held the claim")
	}
	if s, c := state(t, pool, n.ID); s != store.StatusRetrying || c != 1 {
		t.Fatalf("db state = %s/%d", s, c)
	}
	_, attempts, err := st.Get(context.Background(), n.ID)
	if err != nil || len(attempts) != 1 {
		t.Fatalf("attempts = %+v, %v", attempts, err)
	}
	a := attempts[0]
	if a.Attempt != 1 || a.Result != "retryable_error" || *a.HTTPStatus != 503 || *a.Error != "HTTP 503" || a.DurationMS != 42 {
		t.Fatalf("attempt row = %+v", a)
	}
}

func TestCompleteAttempt_StaleCompletionIgnored(t *testing.T) {
	st, pool := newStore(t)
	n := createAccepted(t, st)
	// Someone else already finished this notification.
	setState(t, pool, n.ID, store.StatusDelivered, 1)

	rec := store.AttemptRecord{NotificationID: n.ID, Attempt: 1, Result: "retryable_error"}
	applied, err := st.CompleteAttempt(context.Background(), rec, store.StatusRetrying)
	if err != nil {
		t.Fatal(err)
	}
	if applied {
		t.Fatal("applied = true for a stale completion; the caller would count it as a status change")
	}
	if s, _ := state(t, pool, n.ID); s != store.StatusDelivered {
		t.Fatalf("stale completion overwrote delivered with %s", s)
	}
}
