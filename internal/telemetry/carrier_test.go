package telemetry

import (
	"context"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

func spanContext(t *testing.T) (context.Context, trace.SpanContext) {
	t.Helper()
	tp := sdktrace.NewTracerProvider()
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })
	ctx, span := tp.Tracer("test").Start(context.Background(), "op")
	t.Cleanup(func() { span.End() })
	return ctx, span.SpanContext()
}

func TestRecordCarrier_RoundTrip(t *testing.T) {
	ctx, sc := spanContext(t)
	prop := propagation.TraceContext{}
	rec := &kgo.Record{}

	prop.Inject(ctx, RecordCarrier{rec})
	got := trace.SpanContextFromContext(prop.Extract(context.Background(), RecordCarrier{rec}))

	if got.TraceID() != sc.TraceID() || got.SpanID() != sc.SpanID() {
		t.Fatalf("extracted %v, want %v", got, sc)
	}
}

func TestRecordCarrier_SetReplacesExistingKey(t *testing.T) {
	rec := &kgo.Record{Headers: []kgo.RecordHeader{{Key: "traceparent", Value: []byte("old")}, {Key: "other", Value: []byte("x")}}}
	c := RecordCarrier{rec}

	c.Set("traceparent", "new")

	if len(rec.Headers) != 2 || c.Get("traceparent") != "new" || c.Get("other") != "x" {
		t.Fatalf("headers = %+v", rec.Headers)
	}
	if keys := c.Keys(); len(keys) != 2 {
		t.Fatalf("keys = %v", keys)
	}
}

func TestMapRoundTrip(t *testing.T) {
	SetPropagator()
	ctx, sc := spanContext(t)

	headers := InjectMap(ctx)
	got := trace.SpanContextFromContext(ExtractMap(context.Background(), headers))

	if headers["traceparent"] == "" || got.TraceID() != sc.TraceID() {
		t.Fatalf("headers %v, extracted %v", headers, got)
	}
}
