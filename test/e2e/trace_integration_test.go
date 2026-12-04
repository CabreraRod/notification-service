//go:build integration

package e2e

import (
	"context"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"notification-service/internal/store"
	"notification-service/internal/telemetry"
)

func TestE2E_SingleTraceAcrossServices(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(tp)
	telemetry.SetPropagator()
	t.Cleanup(func() { otel.SetTracerProvider(prev); _ = tp.Shutdown(context.Background()) })

	s := StartStack(t, StackConfig{})
	id := post(t, s, "traced", "mode=fail_first&n=1") // one failure, one retry, one success
	s.WaitStatus(id, store.StatusDelivered, 30*time.Second)
	// The worker commits the status before its span ends; poll until it has.
	deadline := time.Now().Add(5 * time.Second)
	for countEnded(recorder, "notification.deliver") < 2 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}

	byName := map[string]int{}
	var traceIDs = map[string]bool{}
	for _, span := range recorder.Ended() {
		attrs := map[string]string{}
		for _, a := range span.Attributes() {
			attrs[string(a.Key)] = a.Value.String()
		}
		// Only look at spans belonging to this notification's journey.
		switch {
		case span.Name() == "POST /v1/notifications",
			span.Name() == "outbox.publish" && attrs["notification.id"] == id,
			span.Name() == "notification.deliver" && attrs["notification.id"] == id,
			strings.HasPrefix(span.Name(), "HTTP POST") || span.Name() == "POST":
			byName[span.Name()]++
			traceIDs[span.SpanContext().TraceID().String()] = true
		}
	}

	if byName["POST /v1/notifications"] != 1 || byName["outbox.publish"] != 1 || byName["notification.deliver"] != 2 {
		t.Fatalf("spans by name = %v", byName)
	}
	clientSpans := byName["HTTP POST"] + byName["POST"]
	if clientSpans != 2 {
		t.Fatalf("outbound webhook client spans = %d, want 2 (spans: %v)", clientSpans, byName)
	}
	if len(traceIDs) != 1 {
		t.Fatalf("spans belong to %d traces, want 1: %v", len(traceIDs), traceIDs)
	}
}

func countEnded(r *tracetest.SpanRecorder, name string) int {
	n := 0
	for _, s := range r.Ended() {
		if s.Name() == name {
			n++
		}
	}
	return n
}
