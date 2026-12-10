package cli

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestBurst_AllDelivered(t *testing.T) {
	api := newFakeAPI(t, func(_ string, reads int) (string, int) {
		if reads < 2 {
			return "accepted", 0
		}
		return "delivered", 1
	})
	var progress int
	r, err := Burst(context.Background(), &Client{API: api.URL}, 25, 5, "http://r/hook?mode=ok",
		time.Millisecond, func(BurstResult) { progress++ })
	if err != nil {
		t.Fatal(err)
	}
	if r.Sent != 25 || r.Accepted != 25 || r.Delivered != 25 || r.Dead != 0 || r.InFlight != 0 || len(r.IDs) != 25 {
		t.Fatalf("got %s (ids %d)", r, len(r.IDs))
	}
	if progress < 2 {
		t.Errorf("progress called %d times, want one per poll (at least 2)", progress)
	}
	if !BurstOK(r, false) {
		t.Error("BurstOK = false for an all-delivered burst")
	}
}

// Ctrl+C or --timeout mid-wait returns the counts so far, with the
// unfinished ones as in flight, not lost.
func TestBurst_CountsAndPartialOnCancel(t *testing.T) {
	api := newFakeAPI(t, func(id string, _ int) (string, int) {
		n, _ := strconv.Atoi(strings.TrimPrefix(id, "n-"))
		if n <= 6 {
			return "delivered", 1
		}
		return "retrying", 1
	})
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	r, err := Burst(ctx, &Client{API: api.URL}, 10, 3, "http://r/hook", 5*time.Millisecond, nil)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want DeadlineExceeded", err)
	}
	if r.Accepted != 10 || r.Delivered != 6 || r.InFlight != 4 || r.Dead != 0 {
		t.Fatalf("got %s", r)
	}
}

func TestBurst_UnreachableKeepsFirstError(t *testing.T) {
	r, err := Burst(context.Background(), &Client{API: closedURL(t)}, 3, 2, "http://r/hook?mode=ok", 10*time.Millisecond, nil)
	if err != nil {
		t.Fatalf("Burst: %v", err)
	}
	var unreachable *UnreachableError
	if !errors.As(r.FirstErr, &unreachable) {
		t.Fatalf("FirstErr = %v, want an UnreachableError", r.FirstErr)
	}
	if r.Rejected != 3 || r.Accepted != 0 {
		t.Fatalf("got %s", r)
	}
}

func TestBurst_RejectionKeepsAPIMessage(t *testing.T) {
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		writeTestJSON(w, http.StatusUnauthorized, map[string]string{"error": "missing or invalid API key"})
	}))
	defer api.Close()
	r, _ := Burst(context.Background(), &Client{API: api.URL}, 2, 2, "http://r/hook", 10*time.Millisecond, nil)
	var apiErr *APIError
	if !errors.As(r.FirstErr, &apiErr) || apiErr.Message != "missing or invalid API key" {
		t.Fatalf("FirstErr = %v, want the API's message", r.FirstErr)
	}
	if !strings.Contains(r.FirstError, "missing or invalid API key") {
		t.Fatalf("FirstError = %q", r.FirstError)
	}
}

func TestBurst_JSONIDsEmptyNotNull(t *testing.T) {
	r, _ := Burst(context.Background(), &Client{API: closedURL(t)}, 1, 1, "http://r/hook", time.Millisecond, nil)
	b, err := json.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(b), `"ids":[]`) {
		t.Errorf("json = %s, want \"ids\":[]", b)
	}
}

func TestBurstOK(t *testing.T) {
	for _, tc := range []struct {
		name       string
		r          BurstResult
		expectDead bool
		want       bool
	}{
		{"all delivered", BurstResult{Accepted: 5, Delivered: 5}, false, true},
		{"one dead when none expected", BurstResult{Accepted: 5, Delivered: 4, Dead: 1}, false, false},
		{"all dead as expected", BurstResult{Accepted: 5, Dead: 5}, true, true},
		{"one delivered when all should die", BurstResult{Accepted: 5, Delivered: 1, Dead: 4}, true, false},
		{"still in flight", BurstResult{Accepted: 5, Delivered: 4, InFlight: 1}, false, false},
		{"a rejection", BurstResult{Accepted: 4, Rejected: 1, Delivered: 4}, false, false},
	} {
		if got := BurstOK(tc.r, tc.expectDead); got != tc.want {
			t.Errorf("%s: BurstOK = %v, want %v", tc.name, got, tc.want)
		}
	}
}
