// Package webhook delivers notifications as signed HTTP POSTs.
package webhook

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

const signaturePrefix = "sha256="

var (
	// ErrBadSignature means the signature header does not match the body.
	ErrBadSignature = errors.New("webhook signature mismatch")
	// ErrStaleTimestamp means the timestamp is outside the allowed window,
	// which is what stops an attacker from replaying a captured request later.
	ErrStaleTimestamp = errors.New("webhook timestamp outside tolerance")
)

// Sign returns the X-Signature header value for body sent at Unix time ts:
//
//	"sha256=" + hex(HMAC-SHA256(secret, "<ts>.<body>"))
//
// Including the timestamp in the signed bytes binds the signature to the time
// it was sent, so the timestamp header cannot be swapped on a replayed request.
func Sign(secret []byte, ts int64, body []byte) string {
	return signaturePrefix + hex.EncodeToString(mac(secret, ts, body))
}

// Verify checks a received webhook. Receivers should call it with the raw
// request body (before any JSON parsing) and their clock.
func Verify(secret []byte, tsHeader, sigHeader string, body []byte, now time.Time, tolerance time.Duration) error {
	ts, err := strconv.ParseInt(tsHeader, 10, 64)
	if err != nil {
		return fmt.Errorf("webhook timestamp %q: %w", tsHeader, ErrBadSignature)
	}
	if age := now.Sub(time.Unix(ts, 0)); age > tolerance || age < -tolerance {
		return ErrStaleTimestamp
	}

	hexSig, ok := strings.CutPrefix(sigHeader, signaturePrefix)
	if !ok {
		return fmt.Errorf("webhook signature missing %q prefix: %w", signaturePrefix, ErrBadSignature)
	}
	got, err := hex.DecodeString(hexSig)
	if err != nil {
		return fmt.Errorf("webhook signature not hex: %w", ErrBadSignature)
	}
	// hmac.Equal compares in constant time.
	if !hmac.Equal(got, mac(secret, ts, body)) {
		return ErrBadSignature
	}
	return nil
}

func mac(secret []byte, ts int64, body []byte) []byte {
	h := hmac.New(sha256.New, secret)
	h.Write([]byte(strconv.FormatInt(ts, 10)))
	h.Write([]byte("."))
	h.Write(body)
	return h.Sum(nil)
}
