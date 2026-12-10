package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"notification-service/internal/cli"
)

func closedURL(t *testing.T) string {
	t.Helper()
	srv := httptest.NewServer(http.NotFoundHandler())
	srv.Close()
	return srv.URL
}

func envFrom(m map[string]string) func(string) string {
	return func(k string) string { return m[k] }
}

// fakeAPI accepts every POST (or answers postCode if set) and reports every
// notification with status; it records the request bodies.
type fakeAPI struct {
	*httptest.Server
	mu       sync.Mutex
	bodies   []string
	auth     []string
	status   string
	postCode int
}

func newFakeAPI(t *testing.T, status string) *fakeAPI {
	t.Helper()
	f := &fakeAPI{status: status}
	f.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		f.mu.Lock()
		f.bodies = append(f.bodies, string(b))
		f.auth = append(f.auth, r.Header.Get("Authorization"))
		n, code := len(f.bodies), f.postCode
		f.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost && code != 0:
			w.WriteHeader(code)
			_, _ = w.Write([]byte(`{"error":"rejected","field":"recipient"}`))
		case r.Method == http.MethodPost:
			w.WriteHeader(http.StatusAccepted)
			fmt.Fprintf(w, `{"id":"n-%d","status":"accepted"}`, n)
		default:
			id := strings.TrimPrefix(r.URL.Path, "/v1/notifications/")
			fmt.Fprintf(w, `{"id":%q,"status":%q,"attempt_count":1,"attempts":[]}`, id, f.status)
		}
	}))
	t.Cleanup(f.Close)
	return f
}

// notifyctl runs the CLI and returns exit code, stdout and stderr.
func notifyctl(t *testing.T, env map[string]string, args ...string) (int, string, string) {
	t.Helper()
	var out, errOut bytes.Buffer
	code := run(context.Background(), args, &out, &errOut, envFrom(env))
	return code, out.String(), errOut.String()
}

func TestRun_UsageErrors(t *testing.T) {
	for _, args := range [][]string{
		{},
		{"frobnicate"},
		{"send", "--mode", "ok", "--to", "http://x"},
		{"send", "--mode", "nope"},
		{"send", "--channel", "email"},
		{"send", "--channel", "email", "--mode", "ok", "--to", "a@b.c"},
		{"send", "--mode", "fail_first", "--n", "0"},
		{"send", "extra-arg"},
		{"send", "--no-such-flag"},
		{"status"},
		{"status", "a", "b"},
		{"follow"},
		{"follow", "id", "--interval", "0s"},
		{"burst"},
		{"burst", "0"},
		{"burst", "ten"},
		{"burst", "5", "--concurrency", "0"},
		{"receiver"},
		{"receiver", "frob"},
		{"metrics", "extra"},
	} {
		code, out, errOut := notifyctl(t, nil, append([]string{"--api", closedURL(t)}, args...)...)
		if code != cli.ExitUsage {
			t.Errorf("%v: exit %d, want %d", args, code, cli.ExitUsage)
		}
		if errOut == "" || out != "" {
			t.Errorf("%v: want a message on stderr only; stdout %q, stderr %q", args, out, errOut)
		}
	}
}

func TestRun_Help(t *testing.T) {
	if code, _, errOut := notifyctl(t, nil, "help"); code != cli.ExitOK || !strings.Contains(errOut, "Commands:") {
		t.Errorf("help: exit %d, stderr %q", code, errOut)
	}
	if code, _, errOut := notifyctl(t, nil, "send", "-h"); code != cli.ExitOK || !strings.Contains(errOut, "-mode") {
		t.Errorf("send -h: exit %d, stderr %q", code, errOut)
	}
}

func TestRun_HelpDoesNotPrintAPIKey(t *testing.T) {
	for _, args := range [][]string{{"send", "-h"}, {"-h"}, {"burst", "-h"}} {
		_, out, errOut := notifyctl(t, map[string]string{"NOTIFYCTL_API_KEY": "supersecret"}, args...)
		if strings.Contains(out+errOut, "supersecret") {
			t.Errorf("%v: help shows the API key:\n%s", args, errOut)
		}
	}
}

func TestRun_APIKeyFlagAndEnvStillApply(t *testing.T) {
	api := newFakeAPI(t, "delivered")
	notifyctl(t, map[string]string{"NOTIFYCTL_API_KEY": "from-env"}, "--api", api.URL, "status", "x")
	notifyctl(t, nil, "--api", api.URL, "--api-key", "from-flag", "status", "x")
	notifyctl(t, nil, "--api", api.URL, "status", "x", "--api-key", "after")
	notifyctl(t, nil, "--api", api.URL, "status", "x")
	want := "Bearer from-env,Bearer from-flag,Bearer after,Bearer dev-api-key"
	if got := strings.Join(api.auth, ","); got != want {
		t.Fatalf("Authorization = %s, want %s", got, want)
	}
}

func TestRun_EnvAndFlagPrecedence(t *testing.T) {
	a, b := newFakeAPI(t, "delivered"), newFakeAPI(t, "delivered")
	notifyctl(t, map[string]string{"NOTIFYCTL_API": a.URL}, "--api", b.URL, "status", "x")
	notifyctl(t, map[string]string{"NOTIFYCTL_API": a.URL}, "status", "x")
	if len(a.bodies) != 1 || len(b.bodies) != 1 {
		t.Fatalf("requests: env server %d, flag server %d; want 1 each", len(a.bodies), len(b.bodies))
	}
}

func TestRun_Unreachable(t *testing.T) {
	for _, args := range [][]string{
		{"health"},
		{"status", "x"},
		{"send"},
		{"burst", "3"},
		{"follow", "some-id", "--timeout", "10s"},
	} {
		url := closedURL(t)
		code, _, errOut := notifyctl(t, nil, append([]string{"--api", url}, args...)...)
		if code != cli.ExitUnreachable {
			t.Errorf("%v: exit %d, want %d; stderr:\n%s", args, code, cli.ExitUnreachable, errOut)
		}
		if !strings.Contains(errOut, "cannot reach "+url) {
			t.Errorf("%v: stderr does not name %s:\n%s", args, url, errOut)
		}
	}
}

func TestRun_JSONOnlyOnStdout(t *testing.T) {
	api := newFakeAPI(t, "delivered")
	for _, args := range [][]string{
		{"--json", "status", "n-1"},
		{"status", "n-1", "--json"}, // flags may follow the id
		{"--json", "send", "--follow", "--interval", "1ms"},
		{"--json", "burst", "3", "--interval", "1ms"},
	} {
		code, out, _ := notifyctl(t, nil, append([]string{"--api", api.URL}, args...)...)
		dec := json.NewDecoder(strings.NewReader(out))
		var v map[string]any
		if err := dec.Decode(&v); err != nil {
			t.Errorf("%v: stdout is not JSON: %v\n%s", args, err, out)
			continue
		}
		if dec.More() {
			t.Errorf("%v: more than one JSON document on stdout:\n%s", args, out)
		}
		if code != cli.ExitOK {
			t.Errorf("%v: exit %d", args, code)
		}
	}
}

func TestRun_SendExitCodesAndRecipient(t *testing.T) {
	api := newFakeAPI(t, "delivered")
	code, out, _ := notifyctl(t, nil, "--api", api.URL, "--receiver-url-for-worker", "http://recv:1",
		"send", "--mode", "fail_first", "--n", "2", "--key", "k1")
	if code != cli.ExitOK || !strings.Contains(out, "HTTP 202") {
		t.Fatalf("exit %d, stdout %q", code, out)
	}
	if want := `"recipient":"http://recv:1/hook?mode=fail_first\u0026n=2"`; !strings.Contains(api.bodies[0], want) {
		t.Errorf("body %s lacks %s", api.bodies[0], want)
	}

	api.postCode = http.StatusBadRequest
	code, out, _ = notifyctl(t, nil, "--api", api.URL, "send", "--to", "not-a-url")
	if code != cli.ExitFailed || !strings.Contains(out, "HTTP 400") || !strings.Contains(out, "recipient: rejected") {
		t.Errorf("rejected send: exit %d, stdout %q", code, out)
	}
}

func TestRun_FollowExitCodes(t *testing.T) {
	for status, want := range map[string]int{"delivered": cli.ExitOK, "dead": cli.ExitFailed} {
		api := newFakeAPI(t, status)
		if code, _, _ := notifyctl(t, nil, "--api", api.URL, "follow", "x", "--interval", "1ms"); code != want {
			t.Errorf("follow ending %s: exit %d, want %d", status, code, want)
		}
	}
	api := newFakeAPI(t, "retrying")
	code, _, errOut := notifyctl(t, nil, "--api", api.URL, "follow", "x", "--interval", "1ms", "--timeout", "300ms")
	if code != cli.ExitUnreachable || !strings.Contains(errOut, "gave up after 300ms; last status retrying") {
		t.Errorf("timeout: exit %d, stderr %q", code, errOut)
	}
}

func TestRun_BurstExitCodes(t *testing.T) {
	for _, tc := range []struct {
		status, mode string
		want         int
	}{
		{"delivered", "ok", cli.ExitOK},
		{"dead", "400", cli.ExitOK}, // all dead is what mode 400 predicts
		{"dead", "ok", cli.ExitFailed},
		{"delivered", "500", cli.ExitFailed},
	} {
		api := newFakeAPI(t, tc.status)
		code, out, _ := notifyctl(t, nil, "--api", api.URL, "burst", "4", "--mode", tc.mode, "--interval", "1ms")
		if code != tc.want {
			t.Errorf("%s ending %s: exit %d, want %d\n%s", tc.mode, tc.status, code, tc.want, out)
		}
	}
	api := newFakeAPI(t, "delivered")
	api.postCode = http.StatusUnauthorized
	code, _, errOut := notifyctl(t, nil, "--api", api.URL, "burst", "2")
	if code != cli.ExitFailed || !strings.Contains(errOut, "no notification was accepted: HTTP 401") {
		t.Errorf("all rejected: exit %d, stderr %q", code, errOut)
	}
}

func TestRun_NoColorWhenNotATerminal(t *testing.T) {
	api := newFakeAPI(t, "delivered")
	_, out, _ := notifyctl(t, nil, "--api", api.URL, "status", "x")
	if strings.Contains(out, "\x1b[") {
		t.Errorf("escape codes in output to a buffer: %q", out)
	}
}

// Ctrl+C mid-wait: the state so far is printed and the exit code is 3. The
// fake API cancels the run's context on the second status read, once the
// first answer has reached the CLI, as pressing Ctrl+C would.
func TestRun_InterruptPrintsStateSoFar(t *testing.T) {
	for _, tc := range []struct {
		args       []string
		wantErr    string
		wantStdout string
	}{
		{[]string{"follow", "x"}, "interrupted; last status retrying", ""},
		{[]string{"burst", "3"}, "interrupted", "in flight 3"},
	} {
		ctx, cancel := context.WithCancel(context.Background())
		var posts, gets int
		var mu sync.Mutex
		api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			if r.Method == http.MethodPost {
				mu.Lock()
				posts++
				n := posts
				mu.Unlock()
				w.WriteHeader(http.StatusAccepted)
				fmt.Fprintf(w, `{"id":"n-%d","status":"accepted"}`, n)
				return
			}
			mu.Lock()
			gets++
			second := gets == 2
			mu.Unlock()
			if second {
				cancel()
			}
			fmt.Fprint(w, `{"id":"x","status":"retrying","attempt_count":1,"attempts":[]}`)
		}))
		var out, errOut bytes.Buffer
		args := append([]string{"--api", api.URL}, append(tc.args, "--interval", "1ms")...)
		code := run(ctx, args, &out, &errOut, envFrom(nil))
		api.Close()
		cancel()
		if code != cli.ExitUnreachable {
			t.Errorf("%v: exit %d, want %d", tc.args, code, cli.ExitUnreachable)
		}
		if !strings.Contains(errOut.String(), tc.wantErr) {
			t.Errorf("%v: stderr %q lacks %q", tc.args, errOut.String(), tc.wantErr)
		}
		if !strings.Contains(out.String(), tc.wantStdout) {
			t.Errorf("%v: stdout %q lacks %q", tc.args, out.String(), tc.wantStdout)
		}
	}
}

// The full-screen menu needs a terminal; without one notifyctl says so
// rather than drawing into a pipe, and no command still prints the usage.
func TestRun_UINeedsATerminal(t *testing.T) {
	code, out, errOut := notifyctl(t, nil, "ui")
	if code != cli.ExitUsage || out != "" || !strings.Contains(errOut, "needs a terminal") {
		t.Fatalf("exit %d, stdout %q, stderr %q", code, out, errOut)
	}
	code, _, errOut = notifyctl(t, nil)
	if code != cli.ExitUsage || !strings.Contains(errOut, "notifyctl ui") {
		t.Fatalf("no command: exit %d, stderr %q", code, errOut)
	}
}
