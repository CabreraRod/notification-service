package cli

import (
	"strings"
	"testing"
)

func TestModeURL(t *testing.T) {
	for _, tc := range []struct {
		base, mode string
		n          int
		want       string
	}{
		{"http://r:8090", "fail_first", 2, "http://r:8090/hook?mode=fail_first&n=2"},
		{"http://r:8090", "ok", 5, "http://r:8090/hook?mode=ok"},
		{"http://r:8090/", "400", 1, "http://r:8090/hook?mode=400"},
		{"http://r:8090", "timeout", 1, "http://r:8090/hook?mode=timeout"},
	} {
		got, err := ModeURL(tc.base, tc.mode, tc.n)
		if err != nil || got != tc.want {
			t.Errorf("ModeURL(%q, %q, %d) = %q, %v; want %q", tc.base, tc.mode, tc.n, got, err, tc.want)
		}
	}
	_, err := ModeURL("http://r:8090", "nope", 1)
	if err == nil || !strings.Contains(err.Error(), "ok, fail_first, 400, 500, timeout") {
		t.Errorf("unknown mode: err = %v, want one listing the valid modes", err)
	}
}

func TestExpectDead(t *testing.T) {
	for _, tc := range []struct {
		mode string
		n    int
		want bool
	}{
		{"400", 1, true}, {"500", 1, true}, {"timeout", 1, true}, {"fail_first", 4, true},
		{"ok", 1, false}, {"fail_first", 3, false}, {"fail_first", 1, false},
	} {
		if got := ExpectDead(tc.mode, tc.n); got != tc.want {
			t.Errorf("ExpectDead(%q, %d) = %v, want %v", tc.mode, tc.n, got, tc.want)
		}
	}
}

func TestNewKey_PrefixedAndUnique(t *testing.T) {
	a, b := NewKey("notifyctl"), NewKey("notifyctl")
	if !strings.HasPrefix(a, "notifyctl-") || a == b {
		t.Fatalf("NewKey gave %q and %q", a, b)
	}
}
