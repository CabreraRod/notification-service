//go:build integration

package api

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"notification-service/internal/store"
	"notification-service/internal/testenv"
)

// TestOpenAPI_RealStoreMatchesSpec runs the API on a real Postgres and checks
// its answers against openapi.yaml: what the database returns (timestamps,
// UUIDs, empty attempt lists) has to fit the schemas too, not just what the
// in-memory fake returns.
func TestOpenAPI_RealStoreMatchesSpec(t *testing.T) {
	pool, err := pgxpool.New(context.Background(), testenv.Postgres(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	h := NewServer(store.New(pool), testAPIKey, slog.New(slog.NewTextHandler(io.Discard, nil)))
	c := newContract(t)

	webhook := `{"channel":"webhook","recipient":"https://x.test/h","payload":{"order":"123"}}`
	email := `{"channel":"email","recipient":"user@example.com","payload":{"subject":"s","body":"b"}}`

	rec := c.call(h, newRequest(http.MethodPost, "/v1/notifications", webhook, authed("it-1")), true)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("create: status %d: %s", rec.Code, rec.Body.String())
	}
	id := decode(t, rec)["id"].(string)

	if rec := c.call(h, newRequest(http.MethodPost, "/v1/notifications", webhook, authed("it-1")), true); rec.Code != http.StatusOK {
		t.Errorf("replay: status %d", rec.Code)
	}
	if rec := c.call(h, newRequest(http.MethodPost, "/v1/notifications", email, authed("it-1")), true); rec.Code != http.StatusUnprocessableEntity {
		t.Errorf("conflict: status %d", rec.Code)
	}
	if rec := c.call(h, newRequest(http.MethodPost, "/v1/notifications", email, authed("it-2")), true); rec.Code != http.StatusAccepted {
		t.Errorf("email: status %d", rec.Code)
	}

	got := decode(t, c.call(h, newRequest(http.MethodGet, "/v1/notifications/"+id, "", authed("")), true))
	if got["status"] != "accepted" || got["attempts"] == nil {
		t.Errorf("get: %v", got)
	}
	if rec := c.call(h, newRequest(http.MethodGet, "/v1/notifications/"+uuid.NewString(), "", authed("")), true); rec.Code != http.StatusNotFound {
		t.Errorf("unknown id: status %d", rec.Code)
	}
	if rec := c.call(h, newRequest(http.MethodGet, "/readyz", "", nil), true); rec.Code != http.StatusOK {
		t.Errorf("readyz: status %d", rec.Code)
	}
}
