package fakereceiver

import (
	"bytes"
	"encoding/json"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"notification-service/internal/delivery/webhook"
)

var secret = []byte("test-secret")

func newServer() *Server {
	return New(Config{Secret: secret, Rand: rand.New(rand.NewPCG(1, 2))})
}

func signedRequest(t *testing.T, target, id string) *http.Request {
	t.Helper()
	body := []byte(`{"hello":"world"}`)
	ts := time.Now().Unix()
	req := httptest.NewRequest(http.MethodPost, target, bytes.NewReader(body))
	req.Header.Set("X-Notification-Id", id)
	req.Header.Set("X-Timestamp", strconv.FormatInt(ts, 10))
	req.Header.Set("X-Signature", webhook.Sign(secret, ts, body))
	return req
}

func send(t *testing.T, s *Server, req *http.Request) int {
	t.Helper()
	rec := httptest.NewRecorder()
	s.ServeHTTP(rec, req)
	return rec.Code
}

func stats(t *testing.T, s *Server) Stats {
	t.Helper()
	rec := httptest.NewRecorder()
	s.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/stats", nil))
	var st Stats
	if err := json.Unmarshal(rec.Body.Bytes(), &st); err != nil {
		t.Fatalf("stats: %v (%s)", err, rec.Body)
	}
	return st
}

func TestFakeReceiver_CountsDuplicates(t *testing.T) {
	s := newServer()
	for range 2 {
		if code := send(t, s, signedRequest(t, "/hook?mode=ok", "id-1")); code != http.StatusOK {
			t.Fatalf("status %d", code)
		}
	}
	send(t, s, signedRequest(t, "/hook?mode=ok", "id-2"))

	if got := stats(t, s); got != (Stats{Received: 3, Unique: 2, Duplicates: 1}) {
		t.Fatalf("stats = %+v", got)
	}
}

func TestFakeReceiver_FailFirst(t *testing.T) {
	s := newServer()
	var codes []int
	for range 3 {
		codes = append(codes, send(t, s, signedRequest(t, "/hook?mode=fail_first&n=2", "id-1")))
	}
	if codes[0] != 500 || codes[1] != 500 || codes[2] != 200 {
		t.Fatalf("codes = %v, want [500 500 200]", codes)
	}
	// Failures are not deliveries: only the 2xx counts.
	if got := stats(t, s); got.Received != 1 {
		t.Fatalf("stats = %+v", got)
	}
}

func TestFakeReceiver_FixedModes(t *testing.T) {
	s := newServer()
	if code := send(t, s, signedRequest(t, "/hook?mode=500", "a")); code != 500 {
		t.Fatalf("mode=500 gave %d", code)
	}
	if code := send(t, s, signedRequest(t, "/hook?mode=400", "b")); code != 400 {
		t.Fatalf("mode=400 gave %d", code)
	}
}

func TestFakeReceiver_RejectsUnsigned401(t *testing.T) {
	s := newServer()
	req := httptest.NewRequest(http.MethodPost, "/hook", bytes.NewReader([]byte(`{}`)))
	req.Header.Set("X-Notification-Id", "id-1")
	if code := send(t, s, req); code != http.StatusUnauthorized {
		t.Fatalf("status %d", code)
	}
	if got := stats(t, s); got.Received != 0 {
		t.Fatalf("unsigned request was counted: %+v", got)
	}
}

func TestFakeReceiver_Reset(t *testing.T) {
	s := newServer()
	send(t, s, signedRequest(t, "/hook", "id-1"))
	rec := httptest.NewRecorder()
	s.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/reset", nil))
	if got := stats(t, s); got != (Stats{}) {
		t.Fatalf("after reset: %+v", got)
	}
}

func TestFakeReceiver_RandomFailureRate(t *testing.T) {
	s := New(Config{Secret: secret, Fail5xxRate: 1, Rand: rand.New(rand.NewPCG(1, 2))})
	if code := send(t, s, signedRequest(t, "/hook", "id-1")); code < 500 {
		t.Fatalf("Fail5xxRate=1 gave %d", code)
	}
}

func TestFakeReceiver_RecordsRequestTimes(t *testing.T) {
	s := newServer()
	send(t, s, signedRequest(t, "/hook?mode=fail_first&n=1", "id-1"))
	time.Sleep(20 * time.Millisecond)
	send(t, s, signedRequest(t, "/hook?mode=fail_first&n=1", "id-1"))

	times := s.RequestTimes("id-1")
	if len(times) != 2 {
		t.Fatalf("got %d request times, want 2 (failed requests count too)", len(times))
	}
	if gap := times[1].Sub(times[0]); gap < 20*time.Millisecond {
		t.Fatalf("gap = %v", gap)
	}
	if len(s.RequestTimes("unknown")) != 0 {
		t.Fatal("unknown id has request times")
	}
}
