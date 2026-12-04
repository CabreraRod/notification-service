package webhook

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"

	"notification-service/internal/delivery"
	"notification-service/internal/store"
)

const (
	// DefaultTimeout bounds one webhook attempt end to end (spec §7.5).
	DefaultTimeout = 5 * time.Second
	// maxResponseBytes is how much of a response body we read before closing
	// it. We only need the status code; the cap stops a hostile or broken
	// receiver from making us download an unbounded body.
	maxResponseBytes = 64 << 10
)

// Sender delivers notifications as signed HTTP POSTs.
type Sender struct {
	secret []byte
	client *http.Client
	now    func() time.Time
}

// NewHTTPClient returns the client the sender uses: a hard per-request
// timeout and no redirect following (a redirect is reported as-is, so a
// misconfigured endpoint fails visibly instead of silently posting elsewhere).
func NewHTTPClient(timeout time.Duration) *http.Client {
	return &http.Client{
		Timeout: timeout,
		// Client spans for outbound webhooks; also injects traceparent into the request.
		Transport: otelhttp.NewTransport(http.DefaultTransport),
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

// NewSender returns a Sender. A nil client means NewHTTPClient(DefaultTimeout);
// a nil now means time.Now.
func NewSender(secret []byte, client *http.Client, now func() time.Time) *Sender {
	if client == nil {
		client = NewHTTPClient(DefaultTimeout)
	}
	if now == nil {
		now = time.Now
	}
	return &Sender{secret: secret, client: client, now: now}
}

// Deliver POSTs n.Payload to n.Recipient with these headers:
//
//	X-Notification-Id  stable across retries, so receivers can deduplicate
//	X-Timestamp        Unix seconds when this attempt was signed
//	X-Signature        sha256=<hex HMAC of "<timestamp>.<body>">, see Sign
func (s *Sender) Deliver(ctx context.Context, n store.Notification) delivery.Result {
	start := time.Now()
	status, err := s.post(ctx, n)
	return delivery.Result{
		Outcome:    Classify(status, err),
		HTTPStatus: status,
		Err:        err,
		Duration:   time.Since(start),
	}
}

func (s *Sender) post(ctx context.Context, n store.Notification) (int, error) {
	body := []byte(n.Payload)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, n.Recipient, bytes.NewReader(body))
	if err != nil {
		return 0, fmt.Errorf("build request: %w", err)
	}
	ts := s.now().Unix()
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "notification-service")
	req.Header.Set("X-Notification-Id", n.ID.String())
	req.Header.Set("X-Timestamp", strconv.FormatInt(ts, 10))
	req.Header.Set("X-Signature", Sign(s.secret, ts, body))

	resp, err := s.client.Do(req)
	if err != nil {
		return 0, err
	}
	// Drain at most maxResponseBytes, then close. Closing an unread body makes
	// the transport drop the connection rather than download the rest.
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxResponseBytes))
	_ = resp.Body.Close()

	if resp.StatusCode/100 != 2 {
		return resp.StatusCode, fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	return resp.StatusCode, nil
}

// Classify maps an HTTP status or transport error to an Outcome:
//
//	2xx                                        Success
//	408, 429, 5xx                              Retryable (the receiver may recover)
//	other 3xx/4xx                              Permanent (retrying won't change the answer)
//	no response (timeout, refused, DNS, TLS)   Retryable
func Classify(status int, err error) delivery.Outcome {
	if status == 0 {
		if err == nil {
			return delivery.Success
		}
		return delivery.Retryable
	}
	switch {
	case status >= 200 && status < 300:
		return delivery.Success
	case status == http.StatusRequestTimeout, status == http.StatusTooManyRequests, status >= 500:
		return delivery.Retryable
	default:
		return delivery.Permanent
	}
}
