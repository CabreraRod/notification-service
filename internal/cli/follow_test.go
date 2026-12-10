package cli

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestFollow_StopsAtTerminalAndReportsChanges(t *testing.T) {
	steps := []struct {
		status   string
		attempts int
	}{{"accepted", 0}, {"retrying", 1}, {"retrying", 1}, {"delivered", 2}}
	api := newFakeAPI(t, func(_ string, reads int) (string, int) {
		s := steps[min(reads, len(steps))-1]
		return s.status, s.attempts
	})
	var changes []string
	n, err := Follow(context.Background(), &Client{API: api.URL}, "n-1", time.Millisecond,
		func(n Notification) { changes = append(changes, n.Status) })
	if err != nil || n.Status != "delivered" {
		t.Fatalf("got %s, %v", n.Status, err)
	}
	if strings.Join(changes, ",") != "accepted,retrying,delivered" {
		t.Errorf("onChange calls = %v; the repeated retrying read must not count", changes)
	}
}

func TestFollow_ContextCancelled(t *testing.T) {
	api := newFakeAPI(t, func(string, int) (string, int) { return "retrying", 1 })
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	n, err := Follow(ctx, &Client{API: api.URL}, "n-1", 5*time.Millisecond, nil)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want DeadlineExceeded", err)
	}
	if n.Status != "retrying" {
		t.Errorf("last notification = %+v, want the last one seen", n)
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

// After a first good read, the API going away (a restart) is waited out, and
// giving up names the last failure.
func TestFollow_RetriesUnreachableAfterFirstRead(t *testing.T) {
	var calls atomic.Int32
	c := &Client{API: "http://api", HTTP: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if calls.Add(1) == 1 {
			return jsonResponse(`{"id":"x","status":"retrying","attempt_count":1}`), nil
		}
		return nil, errNetDown
	})}}
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond) // room for 3+ polls on a busy machine
	defer cancel()
	n, err := Follow(ctx, c, "x", 5*time.Millisecond, nil)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want DeadlineExceeded", err)
	}
	if !strings.Contains(err.Error(), "last error: cannot reach http://api/v1/notifications/x") {
		t.Errorf("err = %q, want it to name the last failure", err)
	}
	if calls.Load() < 3 || n.Status != "retrying" {
		t.Errorf("calls = %d, last = %+v; want several retries and the last good read", calls.Load(), n)
	}
}

// The deadline can fire while a request is in flight rather than between
// polls; the last failure must still be named.
func TestFollow_DeadlineDuringRequestKeepsLastError(t *testing.T) {
	var calls atomic.Int32
	c := &Client{API: "http://api", HTTP: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		switch calls.Add(1) {
		case 1:
			return jsonResponse(`{"id":"x","status":"retrying","attempt_count":1}`), nil
		case 2:
			return nil, errNetDown
		}
		<-r.Context().Done() // hang until the deadline
		return nil, r.Context().Err()
	})}}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err := Follow(ctx, c, "x", time.Millisecond, nil)
	if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "last error: cannot reach") {
		t.Fatalf("err = %q, want DeadlineExceeded naming the last failure", err)
	}
}

// Once the API answers again, an outage earlier in the wait is no longer the
// reason for giving up and must not be reported as one.
func TestFollow_RecoveredAPIClearsLastError(t *testing.T) {
	var calls atomic.Int32
	c := &Client{API: "http://api", HTTP: &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		if calls.Add(1) == 2 {
			return nil, errNetDown
		}
		return jsonResponse(`{"id":"x","status":"retrying","attempt_count":1}`), nil
	})}}
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	_, err := Follow(ctx, c, "x", 5*time.Millisecond, nil)
	if !errors.Is(err, context.DeadlineExceeded) || strings.Contains(err.Error(), "last error") {
		t.Fatalf("err = %q, want a bare DeadlineExceeded: the API answered after the outage", err)
	}
	if calls.Load() < 3 {
		t.Fatalf("calls = %d, want reads after the outage", calls.Load())
	}
}

func TestFollow_APIErrorStops(t *testing.T) {
	c := &Client{API: "http://api", HTTP: &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		resp := jsonResponse(`{"error":"notification not found"}`)
		resp.StatusCode = http.StatusNotFound
		return resp, nil
	})}}
	_, err := Follow(context.Background(), c, "x", time.Millisecond, nil)
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.HTTPStatus != 404 {
		t.Fatalf("err = %v, want a 404 APIError", err)
	}
}

func jsonResponse(body string) *http.Response {
	return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"application/json"}},
		Body: io.NopCloser(strings.NewReader(body))}
}
