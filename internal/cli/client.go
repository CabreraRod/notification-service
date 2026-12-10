// Package cli holds the logic behind cmd/notifyctl: small HTTP clients for the
// API, the fake receiver and Prometheus, the follow and burst loops, and the
// output formatting. It talks to the service only over HTTP, like any client.
package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// Client reaches the three HTTP endpoints the CLI uses.
type Client struct {
	API        string // e.g. http://localhost:8080
	APIKey     string
	Receiver   string // the fake receiver, as seen from where the CLI runs
	Prometheus string
	HTTP       *http.Client // nil: a client with a 10 s timeout
}

var defaultHTTP = &http.Client{Timeout: 10 * time.Second}

func (c *Client) http() *http.Client {
	if c.HTTP != nil {
		return c.HTTP
	}
	return defaultHTTP
}

// UnreachableError means a request never got an HTTP response.
type UnreachableError struct {
	URL string
	Err error
}

func (e *UnreachableError) Error() string { return "cannot reach " + e.URL + ": " + e.Err.Error() }
func (e *UnreachableError) Unwrap() error { return e.Err }

// APIError is a non-success answer from the API.
type APIError struct {
	HTTPStatus int
	Message    string
	Field      string
}

func (e *APIError) Error() string {
	msg := fmt.Sprintf("HTTP %d  ", e.HTTPStatus)
	if e.Field != "" {
		msg += e.Field + ": "
	}
	return msg + e.Message
}

// SendRequest is the body of POST /v1/notifications.
type SendRequest struct {
	Channel   string          `json:"channel"`
	Recipient string          `json:"recipient"`
	Payload   json.RawMessage `json:"payload"`
}

// SendResult is what the API answered. A 4xx or 5xx is a result, not an error.
type SendResult struct {
	HTTPStatus int    `json:"http_status"`
	Replayed   bool   `json:"replayed"`
	Key        string `json:"idempotency_key"`
	ID         string `json:"id,omitempty"`
	Status     string `json:"status,omitempty"`
	Error      string `json:"error,omitempty"`
	Field      string `json:"field,omitempty"`
}

// Attempt is one delivery attempt as the API reports it.
type Attempt struct {
	Attempt    int       `json:"attempt"`
	Result     string    `json:"result"`
	HTTPStatus *int      `json:"http_status"`
	Error      *string   `json:"error"`
	DurationMS int       `json:"duration_ms"`
	CreatedAt  time.Time `json:"created_at"`
}

// Notification is the body of GET /v1/notifications/{id}.
type Notification struct {
	ID           string    `json:"id"`
	Channel      string    `json:"channel"`
	Recipient    string    `json:"recipient"`
	Status       string    `json:"status"`
	AttemptCount int       `json:"attempt_count"`
	CreatedAt    time.Time `json:"created_at"`
	UpdatedAt    time.Time `json:"updated_at"`
	Attempts     []Attempt `json:"attempts"`
}

// Health holds the HTTP status of /healthz and /readyz.
type Health struct {
	Healthz int `json:"healthz"`
	Readyz  int `json:"readyz"`
}

// IsTerminal reports whether a notification has reached its final status.
func IsTerminal(status string) bool { return status == "delivered" || status == "dead" }

type errorBody struct {
	Error string `json:"error"`
	Field string `json:"field"`
}

// Send submits one notification under the given idempotency key.
func (c *Client) Send(ctx context.Context, key string, r SendRequest) (SendResult, error) {
	body := encodeSend(r)
	resp, data, err := c.do(ctx, http.MethodPost, c.API+"/v1/notifications", body, map[string]string{
		"Authorization":   "Bearer " + c.APIKey,
		"Idempotency-Key": key,
		"Content-Type":    "application/json",
	})
	if err != nil {
		return SendResult{}, err
	}
	res := SendResult{HTTPStatus: resp.StatusCode, Key: key,
		Replayed: resp.Header.Get("Idempotent-Replayed") == "true"}
	if resp.StatusCode < 300 {
		var ok struct {
			ID     string `json:"id"`
			Status string `json:"status"`
		}
		if err := json.Unmarshal(data, &ok); err != nil {
			return res, fmt.Errorf("decode response: %w", err)
		}
		res.ID, res.Status = ok.ID, ok.Status
		return res, nil
	}
	res.Error, res.Field = decodeError(data)
	return res, nil
}

// encodeSend writes the request body by hand so that a payload that is not
// valid JSON still goes out as given: showing the API's answer to it is the
// point (json.Marshal would refuse an invalid json.RawMessage).
func encodeSend(r SendRequest) []byte {
	channel, _ := json.Marshal(r.Channel) // strings always encode
	recipient, _ := json.Marshal(r.Recipient)
	payload := r.Payload
	if len(payload) == 0 {
		payload = json.RawMessage("null")
	}
	var b bytes.Buffer
	b.WriteString(`{"channel":`)
	b.Write(channel)
	b.WriteString(`,"recipient":`)
	b.Write(recipient)
	b.WriteString(`,"payload":`)
	b.Write(payload)
	b.WriteString(`}`)
	return b.Bytes()
}

// Get returns a notification with its attempts.
func (c *Client) Get(ctx context.Context, id string) (Notification, error) {
	resp, data, err := c.do(ctx, http.MethodGet, c.API+"/v1/notifications/"+url.PathEscape(id), nil,
		map[string]string{"Authorization": "Bearer " + c.APIKey})
	if err != nil {
		return Notification{}, err
	}
	if resp.StatusCode != http.StatusOK {
		msg, field := decodeError(data)
		return Notification{}, &APIError{HTTPStatus: resp.StatusCode, Message: msg, Field: field}
	}
	var n Notification
	if err := json.Unmarshal(data, &n); err != nil {
		return Notification{}, fmt.Errorf("decode notification: %w", err)
	}
	return n, nil
}

// Health checks the API's liveness and readiness endpoints.
func (c *Client) Health(ctx context.Context) (Health, error) {
	var h Health
	for _, p := range []struct {
		path string
		dst  *int
	}{{"/healthz", &h.Healthz}, {"/readyz", &h.Readyz}} {
		resp, _, err := c.do(ctx, http.MethodGet, c.API+p.path, nil, nil)
		if err != nil {
			return h, err
		}
		*p.dst = resp.StatusCode
	}
	return h, nil
}

// response is what do keeps of an HTTP response; the body is already read
// and closed.
type response struct {
	StatusCode int
	Header     http.Header
}

// do sends a request and reads the whole response body. Only transport
// failures are errors; any HTTP status is returned to the caller.
func (c *Client) do(ctx context.Context, method, rawURL string, body []byte, headers map[string]string) (response, []byte, error) {
	var rd io.Reader
	if body != nil {
		rd = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, rawURL, rd)
	if err != nil {
		return response{}, nil, fmt.Errorf("build request for %s: %w", rawURL, err)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := c.http().Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return response{}, nil, ctx.Err()
		}
		return response{}, nil, &UnreachableError{URL: rawURL, Err: unwrapURLError(err)}
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return response{}, nil, &UnreachableError{URL: rawURL, Err: err}
	}
	return response{StatusCode: resp.StatusCode, Header: resp.Header}, data, nil
}

// unwrapURLError drops net/http's "Get \"<url>\": " prefix, since
// UnreachableError already names the URL.
func unwrapURLError(err error) error {
	var ue *url.Error
	if errors.As(err, &ue) {
		return ue.Err
	}
	return err
}

// decodeError reads the API's {"error","field"} body, falling back to the raw
// text when the body is something else (a proxy page, say).
func decodeError(data []byte) (msg, field string) {
	var e errorBody
	if err := json.Unmarshal(data, &e); err == nil && e.Error != "" {
		return e.Error, e.Field
	}
	return strings.TrimSpace(string(data)), ""
}
