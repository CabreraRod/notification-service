package api

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/mail"
	"net/url"
)

const (
	channelWebhook = "webhook"
	channelEmail   = "email"

	maxIdempotencyKeyLen = 255
)

// CreateRequest is the body of POST /v1/notifications.
type CreateRequest struct {
	Channel   string          `json:"channel"`
	Recipient string          `json:"recipient"`
	Payload   json.RawMessage `json:"payload"`
}

// ValidationError describes why a request was rejected. Field names the
// offending JSON field ("body" when the body itself is unusable).
type ValidationError struct {
	Field string
	Msg   string
}

func (e *ValidationError) Error() string { return e.Field + ": " + e.Msg }

func invalid(field, format string, args ...any) error {
	return &ValidationError{Field: field, Msg: fmt.Sprintf(format, args...)}
}

// ParseCreateRequest decodes and validates a create request body.
// Unknown fields and trailing data are rejected so that typos fail loudly.
func ParseCreateRequest(body []byte) (CreateRequest, error) {
	var r CreateRequest
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&r); err != nil {
		return CreateRequest{}, invalid("body", "invalid JSON: %v", err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return CreateRequest{}, invalid("body", "unexpected data after the JSON object")
	}

	payload, err := decodePayloadObject(r.Payload)
	if err != nil {
		return CreateRequest{}, err
	}

	switch r.Channel {
	case channelWebhook:
		if err := validateWebhookURL(r.Recipient); err != nil {
			return CreateRequest{}, err
		}
	case channelEmail:
		if err := validateEmail(r.Recipient, payload); err != nil {
			return CreateRequest{}, err
		}
	case "":
		return CreateRequest{}, invalid("channel", "is required")
	default:
		return CreateRequest{}, invalid("channel", "must be %q or %q", channelWebhook, channelEmail)
	}
	return r, nil
}

// decodePayloadObject requires the payload to be a JSON object.
func decodePayloadObject(raw json.RawMessage) (map[string]any, error) {
	if len(raw) == 0 {
		return nil, invalid("payload", "is required")
	}
	var obj map[string]any
	if err := json.Unmarshal(raw, &obj); err != nil || obj == nil {
		return nil, invalid("payload", "must be a JSON object")
	}
	return obj, nil
}

func validateWebhookURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return invalid("recipient", "must be an absolute http or https URL")
	}
	return nil
}

func validateEmail(recipient string, payload map[string]any) error {
	addr, err := mail.ParseAddress(recipient)
	if err != nil || addr.Address != recipient {
		return invalid("recipient", "must be a bare email address like user@example.com")
	}
	for _, field := range []string{"subject", "body"} {
		if _, ok := payload[field].(string); !ok {
			return invalid("payload."+field, "is required and must be a string for email")
		}
	}
	return nil
}

// Hash returns the request fingerprint stored next to the idempotency key.
// The payload is decoded and re-encoded so that object key order does not
// matter: encoding/json writes map keys in sorted order. Numbers are kept as
// json.Number (exact text), not float64, so large integers stay distinct.
func (r CreateRequest) Hash() (string, error) {
	var payload any
	dec := json.NewDecoder(bytes.NewReader(r.Payload))
	dec.UseNumber()
	if err := dec.Decode(&payload); err != nil {
		return "", fmt.Errorf("hash payload: %w", err)
	}
	canonical, err := json.Marshal(struct {
		Channel   string `json:"channel"`
		Recipient string `json:"recipient"`
		Payload   any    `json:"payload"`
	}{r.Channel, r.Recipient, payload})
	if err != nil {
		return "", fmt.Errorf("hash: %w", err)
	}
	sum := sha256.Sum256(canonical)
	return hex.EncodeToString(sum[:]), nil
}

// ValidateIdempotencyKey accepts 1–255 printable ASCII characters.
func ValidateIdempotencyKey(k string) error {
	if k == "" {
		return invalid("Idempotency-Key", "header is required")
	}
	if len(k) > maxIdempotencyKeyLen {
		return invalid("Idempotency-Key", "must be at most %d characters", maxIdempotencyKeyLen)
	}
	for i := 0; i < len(k); i++ {
		if k[i] < 0x20 || k[i] > 0x7e {
			return invalid("Idempotency-Key", "must be printable ASCII")
		}
	}
	return nil
}
