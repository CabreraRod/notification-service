// Package api is the HTTP front door: it validates requests and turns them
// into notification + outbox rows through NotificationStore.
package api

import (
	"context"
	"log/slog"
	"net/http"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/swaggest/swgui/v5emb"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"

	"notification-service/internal/store"
	"notification-service/internal/telemetry"
	"notification-service/openapi"
)

// maxBodyBytes caps request bodies; larger requests get 413.
const maxBodyBytes = 1 << 20

// NotificationStore is what the API needs from persistence.
type NotificationStore interface {
	Create(ctx context.Context, in store.NewNotification) (store.Notification, bool, error)
	Get(ctx context.Context, id uuid.UUID) (store.Notification, []store.Attempt, error)
	Ping(ctx context.Context) error
}

type server struct {
	store  NotificationStore
	logger *slog.Logger
}

// NewServer returns the API's http.Handler. Routes under /v1 require
// "Authorization: Bearer <apiKey>"; health, metrics and the API docs
// (/openapi.yaml, /docs) are open.
func NewServer(st NotificationStore, apiKey string, logger *slog.Logger) http.Handler {
	h, _ := newServer(st, apiKey, logger)
	return h
}

// newServer is NewServer that also returns the patterns of the API's routes,
// so the tests can check each one is in the OpenAPI document. The
// documentation routes themselves are not in the list.
func newServer(st NotificationStore, apiKey string, logger *slog.Logger) (http.Handler, []string) {
	s := &server{store: st, logger: logger}
	auth := requireAPIKey(apiKey)

	mux := http.NewServeMux()
	var patterns []string
	handle := func(pattern string, h http.Handler) {
		mux.Handle(pattern, h)
		patterns = append(patterns, pattern)
	}
	// traced registers h and starts a server span named after the pattern
	// (low cardinality: "GET /v1/notifications/{id}", not the raw path).
	traced := func(pattern string, h http.Handler) {
		handle(pattern, otelhttp.NewHandler(telemetry.InstrumentRoute(pattern, h), pattern))
	}
	traced("POST /v1/notifications", auth(http.HandlerFunc(s.createNotification)))
	traced("GET /v1/notifications/{id}", auth(http.HandlerFunc(s.getNotification)))
	handle("GET /healthz", http.HandlerFunc(s.healthz))
	handle("GET /readyz", http.HandlerFunc(s.readyz))
	handle("GET /metrics", promhttp.Handler())

	// API documentation, open like the health endpoints: the spec and a
	// Swagger UI that renders it, with its assets embedded in the binary.
	mux.HandleFunc("GET /openapi.yaml", serveSpec)
	docs := v5emb.New("notification-service API", "/openapi.yaml", "/docs/")
	mux.Handle("GET /docs", docs)
	mux.Handle("GET /docs/", docs)
	return mux, patterns
}

func serveSpec(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/yaml")
	_, _ = w.Write(openapi.Spec) // client went away; nothing useful to do
}
