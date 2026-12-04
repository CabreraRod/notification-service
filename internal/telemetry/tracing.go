// Package telemetry sets up tracing, logging and metrics for every binary.
package telemetry

import (
	"context"
	"fmt"
	"os"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

// TracerName is the instrumentation scope for this service's own spans.
const TracerName = "notification-service"

// SetPropagator installs W3C trace context + baggage as the global propagator.
func SetPropagator() {
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{}, propagation.Baggage{}))
}

// SetupTracing installs the global tracer provider. When
// OTEL_EXPORTER_OTLP_ENDPOINT is set, spans are exported over OTLP/gRPC
// (to Jaeger locally); otherwise tracing stays a no-op but trace context is
// still propagated. Call the returned function on shutdown to flush spans.
func SetupTracing(ctx context.Context, service string) (shutdown func(context.Context) error, err error) {
	SetPropagator()
	if os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT") == "" {
		return func(context.Context) error { return nil }, nil
	}

	exporter, err := otlptracegrpc.New(ctx) // reads OTEL_EXPORTER_OTLP_* env vars
	if err != nil {
		return nil, fmt.Errorf("otlp exporter: %w", err)
	}
	// Schemaless on purpose: merging attributes that declare a semconv schema
	// with the SDK default resource fails whenever their versions differ.
	res, err := resource.Merge(resource.Default(),
		resource.NewSchemaless(attribute.String("service.name", service)))
	if err != nil {
		return nil, fmt.Errorf("otel resource: %w", err)
	}
	tp := sdktrace.NewTracerProvider(sdktrace.WithBatcher(exporter), sdktrace.WithResource(res))
	otel.SetTracerProvider(tp)
	return tp.Shutdown, nil
}
