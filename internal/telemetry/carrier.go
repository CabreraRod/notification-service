package telemetry

import (
	"context"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
)

// RecordCarrier lets OpenTelemetry read and write W3C trace context
// (traceparent/tracestate) in Kafka record headers. This is how one trace
// follows a notification from the API through Kafka into the worker.
type RecordCarrier struct{ *kgo.Record }

var _ propagation.TextMapCarrier = RecordCarrier{}

// Get returns the value of the first header named key.
func (c RecordCarrier) Get(key string) string {
	for _, h := range c.Headers {
		if h.Key == key {
			return string(h.Value)
		}
	}
	return ""
}

// Set replaces header key, or appends it. Replacing matters: a retry record
// built from a consumed one must not carry two traceparent headers.
func (c RecordCarrier) Set(key, value string) {
	for i, h := range c.Headers {
		if h.Key == key {
			c.Headers[i].Value = []byte(value)
			return
		}
	}
	c.Headers = append(c.Headers, kgo.RecordHeader{Key: key, Value: []byte(value)})
}

// Keys lists the header names.
func (c RecordCarrier) Keys() []string {
	keys := make([]string, len(c.Headers))
	for i, h := range c.Headers {
		keys[i] = h.Key
	}
	return keys
}

// InjectMap returns ctx's trace context as a string map, the form stored in
// the outbox headers column and copied onto Kafka records by the relay.
func InjectMap(ctx context.Context) map[string]string {
	m := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, m)
	return m
}

// ExtractMap returns ctx with the trace context found in m.
func ExtractMap(ctx context.Context, m map[string]string) context.Context {
	return otel.GetTextMapPropagator().Extract(ctx, propagation.MapCarrier(m))
}

// ExtractRecord returns ctx with the trace context found in rec's headers.
func ExtractRecord(ctx context.Context, rec *kgo.Record) context.Context {
	return otel.GetTextMapPropagator().Extract(ctx, RecordCarrier{rec})
}
