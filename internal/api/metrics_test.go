package api

import (
	"net/http"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"notification-service/internal/telemetry"
)

func TestAcceptedCounter_NotIncrementedOnReplay(t *testing.T) {
	h := newTestServer(newFakeStore())
	counter := telemetry.AcceptedTotal.WithLabelValues("webhook")
	before := testutil.ToFloat64(counter)

	do(t, h, http.MethodPost, "/v1/notifications", validBody, authed("metrics-k1"))
	do(t, h, http.MethodPost, "/v1/notifications", validBody, authed("metrics-k1")) // replay

	if got := testutil.ToFloat64(counter) - before; got != 1 {
		t.Fatalf("accepted counter grew by %v, want 1 (replays are not new notifications)", got)
	}
}

func TestRouteLabel_UsesPattern(t *testing.T) {
	h := newTestServer(newFakeStore())
	do(t, h, http.MethodGet, "/v1/notifications/"+uuid.NewString(), "", authed(""))

	families, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatal(err)
	}
	var routes []string
	for _, f := range families {
		if f.GetName() != "notif_http_request_duration_seconds" {
			continue
		}
		for _, m := range f.GetMetric() {
			for _, l := range m.GetLabel() {
				if l.GetName() == "route" {
					routes = append(routes, l.GetValue())
				}
			}
		}
	}
	joined := strings.Join(routes, ",")
	if !strings.Contains(joined, "/v1/notifications/{id}") {
		t.Fatalf("route labels = %v, want the pattern /v1/notifications/{id}", routes)
	}
	if strings.Contains(joined, "/v1/notifications/0") || strings.Count(joined, "-") > 0 {
		t.Fatalf("raw path leaked into route label: %v", routes)
	}
}

func TestMetricsEndpoint_NoAuth(t *testing.T) {
	rec := do(t, newTestServer(newFakeStore()), http.MethodGet, "/metrics", "", nil)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "notif_accepted_total") {
		t.Fatalf("status %d, body has accepted metric: %v", rec.Code, strings.Contains(rec.Body.String(), "notif_accepted_total"))
	}
}
