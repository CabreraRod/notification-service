package cli

import (
	"fmt"
	"net/url"
	"strconv"
	"strings"

	"github.com/google/uuid"
)

// Modes are the fake receiver's failure modes (internal/fakereceiver).
var Modes = []string{"ok", "fail_first", "400", "500", "timeout"}

// ModeURL builds the fake-receiver webhook URL for a mode. base is the
// receiver as the worker sees it, e.g. http://fakereceiver:8090. n is used
// only by fail_first: how many requests fail before one succeeds.
func ModeURL(base, mode string, n int) (string, error) {
	valid := false
	for _, m := range Modes {
		valid = valid || m == mode
	}
	if !valid {
		return "", fmt.Errorf("unknown mode %q (valid: %s)", mode, strings.Join(Modes, ", "))
	}
	q := url.Values{"mode": {mode}}
	if mode == "fail_first" {
		q.Set("n", strconv.Itoa(n))
	}
	// Encode sorts keys, so "mode" comes before "n".
	return strings.TrimRight(base, "/") + "/hook?" + q.Encode(), nil
}

// ExpectDead reports whether every notification sent in this mode should end
// dead: permanent errors, and failures that outlast the 4 attempts allowed.
func ExpectDead(mode string, n int) bool {
	switch mode {
	case "400", "500", "timeout":
		return true
	case "fail_first":
		return n >= 4
	}
	return false
}

// NewKey returns a fresh idempotency key with a readable prefix.
func NewKey(prefix string) string { return prefix + "-" + uuid.NewString() }
