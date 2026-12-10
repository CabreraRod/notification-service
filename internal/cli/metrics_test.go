package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"notification-service/internal/fakereceiver"
)

// fakePrometheus answers /api/v1/query with results[query], or an empty vector.
func fakePrometheus(t *testing.T, results map[string]string) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		res, ok := results[r.URL.Query().Get("query")]
		if !ok {
			res = "[]"
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":` + res + `}}`))
	}))
	t.Cleanup(srv.Close)
	return srv
}

const (
	qP50 = "histogram_quantile(0.5, sum by (le) (rate(notif_e2e_delivery_seconds_bucket[5m])))"
	qP99 = "histogram_quantile(0.99, sum by (le) (rate(notif_e2e_delivery_seconds_bucket[5m])))"
)

// A fresh stack: no series yet, and the quantile of nothing is NaN.
func TestMetrics_EmptyAndNaN(t *testing.T) {
	prom := fakePrometheus(t, map[string]string{
		qP50: `[{"metric":{},"value":[1700000000,"NaN"]}]`,
	})
	m, err := (&Client{Prometheus: prom.URL}).Metrics(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(m.Accepted) != 0 || m.ConsumerLag != 0 {
		t.Errorf("got %+v, want empty counters and 0 lag", m)
	}
	if !math.IsNaN(m.E2EP50) || !math.IsNaN(m.E2EP99) {
		t.Errorf("p50 %v, p99 %v; want NaN for both (NaN answer, empty answer)", m.E2EP50, m.E2EP99)
	}

	var out bytes.Buffer
	(&Printer{Out: &out}).Metrics(m)
	if !strings.Contains(out.String(), "p50 —  p99 —") || strings.Contains(out.String(), "NaN") {
		t.Errorf("human output:\n%s", out.String())
	}
	if !strings.Contains(out.String(), "total               0          0          0") {
		t.Errorf("want zero totals:\n%s", out.String())
	}

	b, err := json.Marshal(m)
	if err != nil {
		t.Fatalf("json: %v", err)
	}
	if !strings.Contains(string(b), `"e2e_p50_seconds":null`) {
		t.Errorf("json = %s, want null quantiles", b)
	}
}

func TestMetrics_ParsesVectors(t *testing.T) {
	prom := fakePrometheus(t, map[string]string{
		"sum by (channel) (notif_accepted_total)":         `[{"metric":{"channel":"webhook"},"value":[1,"100"]},{"metric":{"channel":"email"},"value":[1,"3"]}]`,
		"sum by (result) (notif_delivery_attempts_total)": `[{"metric":{"result":"success"},"value":[1,"98"]},{"metric":{"result":"retryable_error"},"value":[1,"7"]}]`,
		"sum(notif_consumer_lag)":                         `[{"metric":{},"value":[1,"12"]}]`,
		qP50:                                              `[{"metric":{},"value":[1,"0.02"]}]`,
		qP99:                                              `[{"metric":{},"value":[1,"0.145"]}]`,
	})
	m, err := (&Client{Prometheus: prom.URL}).Metrics(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if m.Accepted["webhook"] != 100 || m.Accepted["email"] != 3 || m.Attempts["success"] != 98 ||
		m.Attempts["retryable_error"] != 7 || m.ConsumerLag != 12 || m.E2EP50 != 0.02 || m.E2EP99 != 0.145 {
		t.Fatalf("got %+v", m)
	}
	var out bytes.Buffer
	(&Printer{Out: &out}).Metrics(m)
	for _, want := range []string{"p50 20ms  p99 145ms", "consumer lag  12", "success 98"} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("output lacks %q:\n%s", want, out.String())
		}
	}
}

func TestMetrics_PrometheusError(t *testing.T) {
	prom := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"status":"error","errorType":"bad_data","error":"parse error"}`))
	}))
	defer prom.Close()
	_, err := (&Client{Prometheus: prom.URL}).Metrics(context.Background())
	if err == nil || !strings.Contains(err.Error(), "parse error") {
		t.Fatalf("err = %v, want Prometheus's error", err)
	}
}

func TestReceiverStatsAndReset(t *testing.T) {
	var reset bool
	recv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "GET /stats":
			writeTestJSON(w, http.StatusOK, fakereceiver.Stats{Received: 5, Unique: 4, Duplicates: 1})
		case "POST /reset":
			reset = true
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer recv.Close()
	c := &Client{Receiver: recv.URL}
	st, err := c.ReceiverStats(context.Background())
	if err != nil || st != (fakereceiver.Stats{Received: 5, Unique: 4, Duplicates: 1}) {
		t.Fatalf("stats = %+v, %v", st, err)
	}
	if err := c.ReceiverReset(context.Background()); err != nil || !reset {
		t.Fatalf("reset: %v (called %v)", err, reset)
	}
}
