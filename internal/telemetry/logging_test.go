package telemetry

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"
)

func TestLogger_AddsTraceID(t *testing.T) {
	ctx, sc := spanContext(t)
	var buf bytes.Buffer

	NewLoggerTo(&buf, "test-svc").InfoContext(ctx, "hello", "notification_id", "n-1")

	var line map[string]any
	if err := json.Unmarshal(buf.Bytes(), &line); err != nil {
		t.Fatalf("not JSON: %q", buf.String())
	}
	if line["trace_id"] != sc.TraceID().String() || line["span_id"] != sc.SpanID().String() {
		t.Fatalf("line = %v", line)
	}
	if line["service"] != "test-svc" || line["notification_id"] != "n-1" {
		t.Fatalf("line = %v", line)
	}
}

func TestLogger_NoSpan_NoTraceFields(t *testing.T) {
	var buf bytes.Buffer
	NewLoggerTo(&buf, "svc").InfoContext(context.Background(), "hello")

	var line map[string]any
	_ = json.Unmarshal(buf.Bytes(), &line)
	if _, ok := line["trace_id"]; ok {
		t.Fatalf("trace_id present without a span: %v", line)
	}
}

func TestLogger_WithKeepsTraceFields(t *testing.T) {
	ctx, sc := spanContext(t)
	var buf bytes.Buffer
	NewLoggerTo(&buf, "svc").With("k", "v").InfoContext(ctx, "hello")

	var line map[string]any
	_ = json.Unmarshal(buf.Bytes(), &line)
	if line["trace_id"] != sc.TraceID().String() || line["k"] != "v" {
		t.Fatalf("line = %v", line)
	}
}
