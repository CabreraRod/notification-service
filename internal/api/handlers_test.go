package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"notification-service/internal/store"
)

const testAPIKey = "test-key"

// fakeStore keeps notifications in memory and applies the same idempotency
// rules as store.Store, so handler tests exercise HTTP mapping only.
type fakeStore struct {
	mu          sync.Mutex
	byKey       map[string]store.Notification
	attempts    map[uuid.UUID][]store.Attempt
	createCalls int
	pingErr     error
}

func newFakeStore() *fakeStore {
	return &fakeStore{byKey: map[string]store.Notification{}, attempts: map[uuid.UUID][]store.Attempt{}}
}

func (f *fakeStore) Create(_ context.Context, in store.NewNotification) (store.Notification, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.createCalls++
	if n, ok := f.byKey[in.IdempotencyKey]; ok {
		if n.RequestHash != in.RequestHash {
			return store.Notification{}, false, store.ErrIdempotencyConflict
		}
		return n, false, nil
	}
	now := time.Now().UTC()
	n := store.Notification{
		ID: uuid.New(), IdempotencyKey: in.IdempotencyKey, RequestHash: in.RequestHash,
		Channel: in.Channel, Recipient: in.Recipient, Payload: in.Payload,
		Status: store.StatusAccepted, CreatedAt: now, UpdatedAt: now,
	}
	f.byKey[in.IdempotencyKey] = n
	return n, true, nil
}

func (f *fakeStore) Get(_ context.Context, id uuid.UUID) (store.Notification, []store.Attempt, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, n := range f.byKey {
		if n.ID == id {
			return n, f.attempts[id], nil
		}
	}
	return store.Notification{}, nil, store.ErrNotFound
}

func (f *fakeStore) Ping(context.Context) error { return f.pingErr }

const validBody = `{"channel":"webhook","recipient":"https://x.test/h","payload":{"a":1}}`

func do(t *testing.T, h http.Handler, method, path, body string, headers map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func authed(key string) map[string]string {
	h := map[string]string{"Authorization": "Bearer " + testAPIKey}
	if key != "" {
		h["Idempotency-Key"] = key
	}
	return h
}

func decode(t *testing.T, rec *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &m); err != nil {
		t.Fatalf("response is not JSON: %q", rec.Body.String())
	}
	return m
}

func newTestServer(st NotificationStore) http.Handler {
	return NewServer(st, testAPIKey, slog.New(slog.NewTextHandler(io.Discard, nil)))
}

func TestCreate_Accepted202(t *testing.T) {
	h := newTestServer(newFakeStore())
	rec := do(t, h, http.MethodPost, "/v1/notifications", validBody, authed("k1"))

	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d, body %s", rec.Code, rec.Body)
	}
	body := decode(t, rec)
	if body["status"] != "accepted" || body["id"] == "" {
		t.Fatalf("body = %v", body)
	}
	if rec.Header().Get("Idempotent-Replayed") != "" {
		t.Fatal("first request must not be marked as replayed")
	}
}

func TestCreate_Replay200WithHeader(t *testing.T) {
	h := newTestServer(newFakeStore())
	first := decode(t, do(t, h, http.MethodPost, "/v1/notifications", validBody, authed("k1")))
	// Same content, different key order: still the same request.
	reordered := `{"payload":{"a":1},"recipient":"https://x.test/h","channel":"webhook"}`
	rec := do(t, h, http.MethodPost, "/v1/notifications", reordered, authed("k1"))

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body %s", rec.Code, rec.Body)
	}
	if rec.Header().Get("Idempotent-Replayed") != "true" {
		t.Fatal("missing Idempotent-Replayed: true")
	}
	if got := decode(t, rec)["id"]; got != first["id"] {
		t.Fatalf("replay id %v != original %v", got, first["id"])
	}
}

func TestCreate_Conflict422(t *testing.T) {
	h := newTestServer(newFakeStore())
	do(t, h, http.MethodPost, "/v1/notifications", validBody, authed("k1"))
	other := `{"channel":"webhook","recipient":"https://x.test/other","payload":{"a":1}}`
	rec := do(t, h, http.MethodPost, "/v1/notifications", other, authed("k1"))

	if rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("status = %d, body %s", rec.Code, rec.Body)
	}
}

func TestCreate_MissingIdempotencyKey400(t *testing.T) {
	st := newFakeStore()
	rec := do(t, newTestServer(st), http.MethodPost, "/v1/notifications", validBody, authed(""))

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d", rec.Code)
	}
	if decode(t, rec)["field"] != "Idempotency-Key" || st.createCalls != 0 {
		t.Fatalf("body %s, createCalls %d", rec.Body, st.createCalls)
	}
}

func TestCreate_Unauthorized401(t *testing.T) {
	cases := map[string]map[string]string{
		"no header":    {"Idempotency-Key": "k1"},
		"wrong key":    {"Idempotency-Key": "k1", "Authorization": "Bearer nope"},
		"basic scheme": {"Idempotency-Key": "k1", "Authorization": "Basic " + testAPIKey},
	}
	for name, headers := range cases {
		t.Run(name, func(t *testing.T) {
			st := newFakeStore()
			rec := do(t, newTestServer(st), http.MethodPost, "/v1/notifications", validBody, headers)
			if rec.Code != http.StatusUnauthorized || st.createCalls != 0 {
				t.Fatalf("status = %d, createCalls = %d", rec.Code, st.createCalls)
			}
		})
	}
}

// Review Focus 5: malformed or oversized requests write nothing.
func TestCreate_RejectsBadBodies(t *testing.T) {
	cases := []struct {
		name string
		body string
		want int
	}{
		{"not json", "not json", http.StatusBadRequest},
		{"payload array", `{"channel":"webhook","recipient":"https://x.test/h","payload":[1]}`, http.StatusBadRequest},
		{"2 MiB body", `{"channel":"webhook","recipient":"https://x.test/h","payload":{"big":"` +
			strings.Repeat("x", 2<<20) + `"}}`, http.StatusRequestEntityTooLarge},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			st := newFakeStore()
			rec := do(t, newTestServer(st), http.MethodPost, "/v1/notifications", tc.body, authed("k1"))
			if rec.Code != tc.want {
				t.Fatalf("status = %d, want %d (body %s)", rec.Code, tc.want, rec.Body)
			}
			if st.createCalls != 0 {
				t.Fatalf("createCalls = %d, want 0", st.createCalls)
			}
		})
	}
}

func TestCreate_StoreFailure500(t *testing.T) {
	h := newTestServer(&failingStore{})
	rec := do(t, h, http.MethodPost, "/v1/notifications", validBody, authed("k1"))
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d", rec.Code)
	}
	if strings.Contains(rec.Body.String(), "connection refused") {
		t.Fatal("internal error details must not leak to clients")
	}
}

type failingStore struct{ fakeStore }

func (*failingStore) Create(context.Context, store.NewNotification) (store.Notification, bool, error) {
	return store.Notification{}, false, errors.New("dial tcp: connection refused")
}

func TestGet_404(t *testing.T) {
	rec := do(t, newTestServer(newFakeStore()), http.MethodGet, "/v1/notifications/"+uuid.NewString(), "", authed(""))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d", rec.Code)
	}
}

func TestGet_BadUUID400(t *testing.T) {
	rec := do(t, newTestServer(newFakeStore()), http.MethodGet, "/v1/notifications/not-a-uuid", "", authed(""))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d", rec.Code)
	}
}

func TestGet_ReturnsAttempts(t *testing.T) {
	st := newFakeStore()
	h := newTestServer(st)
	created := decode(t, do(t, h, http.MethodPost, "/v1/notifications", validBody, authed("k1")))
	id := uuid.MustParse(created["id"].(string))
	code, msg := 503, "HTTP 503"
	st.attempts[id] = []store.Attempt{
		{Attempt: 1, Result: "retryable_error", HTTPStatus: &code, Error: &msg, DurationMS: 30},
		{Attempt: 2, Result: "success", DurationMS: 12},
	}

	rec := do(t, h, http.MethodGet, "/v1/notifications/"+id.String(), "", authed(""))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	var got struct {
		ID           string `json:"id"`
		Channel      string `json:"channel"`
		Recipient    string `json:"recipient"`
		Status       string `json:"status"`
		AttemptCount int    `json:"attempt_count"`
		Attempts     []struct {
			Attempt    int     `json:"attempt"`
			Result     string  `json:"result"`
			HTTPStatus *int    `json:"http_status"`
			Error      *string `json:"error"`
			DurationMS int     `json:"duration_ms"`
		} `json:"attempts"`
	}
	if err := json.NewDecoder(bytes.NewReader(rec.Body.Bytes())).Decode(&got); err != nil {
		t.Fatal(err)
	}
	if got.ID != id.String() || got.Channel != "webhook" || got.Recipient != "https://x.test/h" || got.Status != "accepted" {
		t.Fatalf("got %+v", got)
	}
	if len(got.Attempts) != 2 || *got.Attempts[0].HTTPStatus != 503 || got.Attempts[1].HTTPStatus != nil {
		t.Fatalf("attempts %+v", got.Attempts)
	}
}

func TestGet_EmptyAttemptsIsArray(t *testing.T) {
	h := newTestServer(newFakeStore())
	created := decode(t, do(t, h, http.MethodPost, "/v1/notifications", validBody, authed("k1")))
	rec := do(t, h, http.MethodGet, "/v1/notifications/"+created["id"].(string), "", authed(""))
	if !strings.Contains(rec.Body.String(), `"attempts":[]`) {
		t.Fatalf("want attempts: [], got %s", rec.Body)
	}
}

func TestReadyz_503WhenPingFails(t *testing.T) {
	st := newFakeStore()
	st.pingErr = errors.New("down")
	if rec := do(t, newTestServer(st), http.MethodGet, "/readyz", "", nil); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d", rec.Code)
	}
	st.pingErr = nil
	if rec := do(t, newTestServer(st), http.MethodGet, "/readyz", "", nil); rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
}

func TestHealthz_NoAuth(t *testing.T) {
	if rec := do(t, newTestServer(newFakeStore()), http.MethodGet, "/healthz", "", nil); rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
}
