package cli

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// closedURL returns the address of a server that is no longer listening.
func closedURL(t *testing.T) string {
	t.Helper()
	srv := httptest.NewServer(http.NotFoundHandler())
	srv.Close()
	return srv.URL
}

func TestBurst_UnreachableKeepsFirstError(t *testing.T) {
	c := &Client{API: closedURL(t), APIKey: "k"}
	r, err := Burst(context.Background(), c, 3, 2, "http://r/hook?mode=ok", 10*time.Millisecond, nil)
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
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"error":"missing or invalid API key"}`))
	}))
	defer api.Close()
	r, _ := Burst(context.Background(), &Client{API: api.URL}, 2, 2, "http://r/hook", 10*time.Millisecond, nil)
	if r.FirstErr == nil || !strings.Contains(r.FirstErr.Error(), "missing or invalid API key") {
		t.Fatalf("FirstErr = %v, want the API's message", r.FirstErr)
	}
	if !strings.Contains(r.FirstError, "missing or invalid API key") {
		t.Fatalf("FirstError = %q", r.FirstError)
	}
}

func TestFollow_UnreachableOnFirstPollFailsFast(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	start := time.Now()
	_, err := Follow(ctx, &Client{API: closedURL(t)}, "id", 10*time.Millisecond, nil)
	var unreachable *UnreachableError
	if !errors.As(err, &unreachable) {
		t.Fatalf("err = %v, want an UnreachableError", err)
	}
	if time.Since(start) > time.Second {
		t.Fatalf("took %s; should fail at once", time.Since(start))
	}
}
