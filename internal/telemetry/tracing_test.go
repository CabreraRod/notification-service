package telemetry

import (
	"context"
	"testing"
)

// Regression: building the resource failed with "conflicting Schema URL"
// when the SDK's default resource and our semconv version disagreed.
func TestSetupTracing_WithExporterConfigured(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://127.0.0.1:1") // nothing listens; export is lazy
	t.Setenv("OTEL_EXPORTER_OTLP_INSECURE", "true")

	shutdown, err := SetupTracing(context.Background(), "test-svc")
	if err != nil {
		t.Fatalf("SetupTracing: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // don't wait on the unreachable collector
	_ = shutdown(ctx)
}

func TestSetupTracing_NoEndpoint_NoOp(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	shutdown, err := SetupTracing(context.Background(), "test-svc")
	if err != nil || shutdown(context.Background()) != nil {
		t.Fatalf("err = %v", err)
	}
}
