package main

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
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

func TestRun_HelpDoesNotPrintAPIKey(t *testing.T) {
	for _, args := range [][]string{{"send", "-h"}, {"-h"}, {"burst", "-h"}} {
		var out, errOut bytes.Buffer
		run(context.Background(), args, &out, &errOut, envFrom(map[string]string{"NOTIFYCTL_API_KEY": "supersecret"}))
		if strings.Contains(out.String()+errOut.String(), "supersecret") {
			t.Errorf("%v: help shows the API key:\n%s", args, errOut.String())
		}
	}
}

func TestRun_APIKeyFlagAndEnvStillApply(t *testing.T) {
	var got []string
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = append(got, r.Header.Get("Authorization"))
		w.WriteHeader(http.StatusNotFound)
	}))
	defer api.Close()
	var out, errOut bytes.Buffer
	run(context.Background(), []string{"--api", api.URL, "status", "x"}, &out, &errOut,
		envFrom(map[string]string{"NOTIFYCTL_API_KEY": "from-env"}))
	run(context.Background(), []string{"--api", api.URL, "--api-key", "from-flag", "status", "x"}, &out, &errOut, envFrom(nil))
	run(context.Background(), []string{"--api", api.URL, "status", "x", "--api-key", "after"}, &out, &errOut, envFrom(nil))
	run(context.Background(), []string{"--api", api.URL, "status", "x"}, &out, &errOut, envFrom(nil))
	want := []string{"Bearer from-env", "Bearer from-flag", "Bearer after", "Bearer dev-api-key"}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("Authorization = %v, want %v", got, want)
	}
}

func TestRun_LongCommandsUnreachableExit3(t *testing.T) {
	for _, args := range [][]string{{"burst", "3"}, {"follow", "some-id", "--timeout", "10s"}} {
		url := closedURL(t)
		var out, errOut bytes.Buffer
		code := run(context.Background(), append([]string{"--api", url}, args...), &out, &errOut, envFrom(nil))
		if code != cli.ExitUnreachable {
			t.Errorf("%v: exit %d, want %d; stderr:\n%s", args, code, cli.ExitUnreachable, errOut.String())
		}
		if !strings.Contains(errOut.String(), url) {
			t.Errorf("%v: stderr does not name %s:\n%s", args, url, errOut.String())
		}
	}
}
