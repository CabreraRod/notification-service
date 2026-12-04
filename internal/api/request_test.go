package api

import (
	"errors"
	"strings"
	"testing"
)

func TestParseCreateRequest(t *testing.T) {
	tests := []struct {
		name      string
		body      string
		wantField string // "" means the request is valid
	}{
		{"valid webhook", `{"channel":"webhook","recipient":"https://x.test/h","payload":{"a":1}}`, ""},
		{"valid http webhook", `{"channel":"webhook","recipient":"http://fakereceiver:8090/hook?mode=ok","payload":{}}`, ""},
		{"valid email", `{"channel":"email","recipient":"a@b.test","payload":{"subject":"s","body":"b"}}`, ""},

		{"unknown channel", `{"channel":"sms","recipient":"+123","payload":{}}`, "channel"},
		{"missing channel", `{"recipient":"https://x.test/h","payload":{}}`, "channel"},
		{"webhook ftp scheme", `{"channel":"webhook","recipient":"ftp://x.test/h","payload":{}}`, "recipient"},
		{"webhook not a url", `{"channel":"webhook","recipient":"not a url","payload":{}}`, "recipient"},
		{"webhook relative url", `{"channel":"webhook","recipient":"/h","payload":{}}`, "recipient"},
		{"email bad address", `{"channel":"email","recipient":"nope","payload":{"subject":"s","body":"b"}}`, "recipient"},
		{"email display name", `{"channel":"email","recipient":"Bob <a@b.test>","payload":{"subject":"s","body":"b"}}`, "recipient"},
		{"email missing subject", `{"channel":"email","recipient":"a@b.test","payload":{"body":"b"}}`, "payload.subject"},
		{"email non-string body", `{"channel":"email","recipient":"a@b.test","payload":{"subject":"s","body":1}}`, "payload.body"},
		{"payload array", `{"channel":"webhook","recipient":"https://x.test/h","payload":[1]}`, "payload"},
		{"payload string", `{"channel":"webhook","recipient":"https://x.test/h","payload":"str"}`, "payload"},
		{"payload null", `{"channel":"webhook","recipient":"https://x.test/h","payload":null}`, "payload"},
		{"payload missing", `{"channel":"webhook","recipient":"https://x.test/h"}`, "payload"},
		{"unknown field", `{"channel":"webhook","recipient":"https://x.test/h","payload":{},"extra":1}`, "body"},
		{"trailing garbage", `{"channel":"webhook","recipient":"https://x.test/h","payload":{}} {}`, "body"},
		{"not json", `not json`, "body"},
		{"empty body", ``, "body"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseCreateRequest([]byte(tc.body))
			if tc.wantField == "" {
				if err != nil {
					t.Fatalf("want valid, got %v", err)
				}
				return
			}
			var verr *ValidationError
			if !errors.As(err, &verr) {
				t.Fatalf("want *ValidationError, got %v", err)
			}
			if verr.Field != tc.wantField {
				t.Fatalf("field = %q, want %q (msg: %s)", verr.Field, tc.wantField, verr.Msg)
			}
		})
	}
}

func TestHash_KeyOrderInsensitive(t *testing.T) {
	a := mustParse(t, `{"channel":"webhook","recipient":"https://x.test/h","payload":{"a":1,"b":2}}`)
	b := mustParse(t, `{"payload":{"b":2,"a":1},"recipient":"https://x.test/h","channel":"webhook"}`)
	c := mustParse(t, `{"channel":"webhook","recipient":"https://x.test/other","payload":{"a":1,"b":2}}`)

	ha, hb, hc := mustHash(t, a), mustHash(t, b), mustHash(t, c)
	if ha != hb {
		t.Fatalf("same content, different key order: %s != %s", ha, hb)
	}
	if ha == hc {
		t.Fatal("different recipient produced the same hash")
	}
	if len(ha) != 64 {
		t.Fatalf("want 64-char sha256 hex, got %q", ha)
	}
}

func TestValidateIdempotencyKey(t *testing.T) {
	tests := []struct {
		key   string
		valid bool
	}{
		{"", false},
		{strings.Repeat("a", 256), false},
		{strings.Repeat("a", 255), true},
		{"k\n", false},
		{"klé", false},
		{"order-123", true},
		{"550e8400-e29b-41d4-a716-446655440000", true},
	}
	for _, tc := range tests {
		err := ValidateIdempotencyKey(tc.key)
		if (err == nil) != tc.valid {
			t.Errorf("ValidateIdempotencyKey(%q) = %v, want valid=%v", tc.key, err, tc.valid)
		}
	}
}

func mustParse(t *testing.T, body string) CreateRequest {
	t.Helper()
	r, err := ParseCreateRequest([]byte(body))
	if err != nil {
		t.Fatalf("parse %s: %v", body, err)
	}
	return r
}

func mustHash(t *testing.T, r CreateRequest) string {
	t.Helper()
	h, err := r.Hash()
	if err != nil {
		t.Fatal(err)
	}
	return h
}

// Regression: the payload was decoded into float64, so integers above 2^53
// that differ only in their last digits hashed the same, and a different
// request was replayed as the original instead of rejected with 422.
func TestHash_LargeIntegersStayDistinct(t *testing.T) {
	a := mustParse(t, `{"channel":"webhook","recipient":"https://x.test/h","payload":{"order":9007199254740993}}`)
	b := mustParse(t, `{"channel":"webhook","recipient":"https://x.test/h","payload":{"order":9007199254740992}}`)
	if mustHash(t, a) == mustHash(t, b) {
		t.Fatal("payloads differing only in a large integer produced the same hash")
	}
}
