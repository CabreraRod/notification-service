package webhook

import (
	"errors"
	"strconv"
	"testing"
	"time"
)

var (
	secret = []byte("s3cret")
	body   = []byte(`{"a":1}`)
)

// Vector computed independently with:
//
//	printf '%s' '1700000000.{"a":1}' | openssl dgst -sha256 -hmac s3cret
const knownSignature = "sha256=1698a50bc74d1ff1db85c4e0a5297c2ad9fdba245d5737cdb789e4cc6e098940"

func TestSign_KnownVector(t *testing.T) {
	if got := Sign(secret, 1700000000, body); got != knownSignature {
		t.Fatalf("got %s\nwant %s", got, knownSignature)
	}
}

func TestVerify_AcceptsValid(t *testing.T) {
	now := time.Unix(1700000060, 0)
	if err := Verify(secret, "1700000000", knownSignature, body, now, 5*time.Minute); err != nil {
		t.Fatalf("valid signature rejected: %v", err)
	}
}

func TestVerify_RejectsTamperedBody(t *testing.T) {
	err := Verify(secret, "1700000000", knownSignature, []byte(`{"a":2}`), time.Unix(1700000000, 0), 5*time.Minute)
	if !errors.Is(err, ErrBadSignature) {
		t.Fatalf("want ErrBadSignature, got %v", err)
	}
}

func TestVerify_RejectsWrongSecret(t *testing.T) {
	err := Verify([]byte("other"), "1700000000", knownSignature, body, time.Unix(1700000000, 0), 5*time.Minute)
	if !errors.Is(err, ErrBadSignature) {
		t.Fatalf("want ErrBadSignature, got %v", err)
	}
}

func TestVerify_RejectsStaleTimestamp(t *testing.T) {
	ts := int64(1700000000)
	sig := Sign(secret, ts, body)
	now := time.Unix(ts, 0).Add(6 * time.Minute)
	err := Verify(secret, strconv.FormatInt(ts, 10), sig, body, now, 5*time.Minute)
	if !errors.Is(err, ErrStaleTimestamp) {
		t.Fatalf("want ErrStaleTimestamp, got %v", err)
	}
}

func TestVerify_RejectsFutureTimestamp(t *testing.T) {
	ts := int64(1700000000)
	now := time.Unix(ts, 0).Add(-6 * time.Minute)
	err := Verify(secret, strconv.FormatInt(ts, 10), Sign(secret, ts, body), body, now, 5*time.Minute)
	if !errors.Is(err, ErrStaleTimestamp) {
		t.Fatalf("want ErrStaleTimestamp, got %v", err)
	}
}

func TestVerify_RejectsMalformedHeaders(t *testing.T) {
	now := time.Unix(1700000000, 0)
	cases := map[string][2]string{
		"no prefix":     {"1700000000", "1698a50bc74d1ff1db85c4e0a5297c2ad9fdba245d5737cdb789e4cc6e098940"},
		"not hex":       {"1700000000", "sha256=zzzz"},
		"empty sig":     {"1700000000", ""},
		"bad timestamp": {"yesterday", knownSignature},
	}
	for name, c := range cases {
		if err := Verify(secret, c[0], c[1], body, now, 5*time.Minute); err == nil {
			t.Errorf("%s: want error", name)
		}
	}
}
