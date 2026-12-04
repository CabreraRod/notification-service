package webhook

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"notification-service/internal/delivery"
	"notification-service/internal/store"
)

func TestClassify(t *testing.T) {
	netErr := &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}
	tests := []struct {
		name   string
		status int
		err    error
		want   delivery.Outcome
	}{
		{"200", 200, nil, delivery.Success},
		{"204", 204, nil, delivery.Success},
		{"301 redirect is not followed", 301, nil, delivery.Permanent},
		{"400", 400, nil, delivery.Permanent},
		{"401", 401, nil, delivery.Permanent},
		{"404", 404, nil, delivery.Permanent},
		{"408 request timeout", 408, nil, delivery.Retryable},
		{"422", 422, nil, delivery.Permanent},
		{"429 too many requests", 429, nil, delivery.Retryable},
		{"500", 500, nil, delivery.Retryable},
		{"503", 503, nil, delivery.Retryable},
		{"deadline exceeded", 0, context.DeadlineExceeded, delivery.Retryable},
		{"connection refused", 0, netErr, delivery.Retryable},
		{"other transport error", 0, errors.New("tls: handshake failure"), delivery.Retryable},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := Classify(tc.status, tc.err); got != tc.want {
				t.Fatalf("Classify(%d, %v) = %v, want %v", tc.status, tc.err, got, tc.want)
			}
		})
	}
}

func notificationFor(url string) store.Notification {
	return store.Notification{
		ID:        uuid.MustParse("6f1c7a52-6a4e-4d3b-9a43-6f43a8a39c11"),
		Channel:   store.ChannelWebhook,
		Recipient: url,
		Payload:   json.RawMessage(`{"hello":"world"}`),
	}
}

func fixedNow() time.Time { return time.Unix(1700000000, 0) }

func TestSender_SendsSignedRequest(t *testing.T) {
	var verifyErr error
	var gotID, gotType string
	var gotBody []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotBody, _ = io.ReadAll(r.Body)
		gotID, gotType = r.Header.Get("X-Notification-Id"), r.Header.Get("Content-Type")
		verifyErr = Verify(secret, r.Header.Get("X-Timestamp"), r.Header.Get("X-Signature"), gotBody, fixedNow(), time.Minute)
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()

	n := notificationFor(srv.URL)
	res := NewSender(secret, nil, fixedNow).Deliver(context.Background(), n)

	if res.Outcome != delivery.Success || res.HTTPStatus != http.StatusAccepted || res.Err != nil {
		t.Fatalf("result = %+v", res)
	}
	if verifyErr != nil {
		t.Fatalf("receiver could not verify signature: %v", verifyErr)
	}
	if gotID != n.ID.String() || gotType != "application/json" || string(gotBody) != `{"hello":"world"}` {
		t.Fatalf("id=%q type=%q body=%s", gotID, gotType, gotBody)
	}
}

func TestSender_Non2xx_ReportsStatusAndError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer srv.Close()

	res := NewSender(secret, nil, fixedNow).Deliver(context.Background(), notificationFor(srv.URL))
	if res.Outcome != delivery.Retryable || res.HTTPStatus != 503 || res.Err == nil {
		t.Fatalf("result = %+v", res)
	}
}

// Review Focus 2: a receiver that never answers.
func TestSender_HangingServer_TimesOutRetryable(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	defer srv.Close()
	defer close(release)

	client := NewHTTPClient(200 * time.Millisecond)
	start := time.Now()
	res := NewSender(secret, client, fixedNow).Deliver(context.Background(), notificationFor(srv.URL))

	if res.Outcome != delivery.Retryable || res.Err == nil {
		t.Fatalf("result = %+v", res)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("took %v, want ~200ms", elapsed)
	}
}

// Review Focus 2: a receiver that streams a huge body after a 200.
func TestSender_HugeBody_NotBuffered(t *testing.T) {
	clientGone := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		chunk := []byte(strings.Repeat("x", 64<<10))
		for i := 0; i < 800; i++ { // 50 MiB
			if _, err := w.Write(chunk); err != nil {
				close(clientGone)
				return
			}
			w.(http.Flusher).Flush()
		}
	}))
	defer srv.Close()

	start := time.Now()
	res := NewSender(secret, nil, fixedNow).Deliver(context.Background(), notificationFor(srv.URL))
	if res.Outcome != delivery.Success {
		t.Fatalf("result = %+v", res)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("took %v: the body was probably read in full", elapsed)
	}
	select {
	case <-clientGone:
	case <-time.After(5 * time.Second):
		t.Fatal("server finished writing 50 MiB: client did not stop reading")
	}
}

func TestSender_ConnectionRefused_Retryable(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	url := srv.URL
	srv.Close() // nothing listens on this port any more

	res := NewSender(secret, nil, fixedNow).Deliver(context.Background(), notificationFor(url))
	if res.Outcome != delivery.Retryable || res.Err == nil {
		t.Fatalf("result = %+v", res)
	}
}

func TestSender_DoesNotFollowRedirects(t *testing.T) {
	var targetHit bool
	target := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { targetHit = true }))
	defer target.Close()
	srv := httptest.NewServer(http.RedirectHandler(target.URL, http.StatusTemporaryRedirect))
	defer srv.Close()

	res := NewSender(secret, nil, fixedNow).Deliver(context.Background(), notificationFor(srv.URL))
	if res.Outcome != delivery.Permanent || res.HTTPStatus != http.StatusTemporaryRedirect || targetHit {
		t.Fatalf("result = %+v, targetHit = %v", res, targetHit)
	}
}
