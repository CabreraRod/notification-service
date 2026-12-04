// Package api is the HTTP front door: it validates requests and turns them
// into notification + outbox rows through NotificationStore.
package api

import (
	"context"
	"log/slog"
	"net/http"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"

	"notification-service/internal/store"
	"notification-service/internal/telemetry"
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
// "Authorization: Bearer <apiKey>"; health endpoints are open.
func NewServer(st NotificationStore, apiKey string, logger *slog.Logger) http.Handler {
	s := &server{store: st, logger: logger}
	auth := requireAPIKey(apiKey)

	mux := http.NewServeMux()
	// route registers h under pattern and starts a server span named after the
	// pattern (low cardinality: "GET /v1/notifications/{id}", not the raw path).
	route := func(pattern string, h http.Handler) {
		mux.Handle(pattern, otelhttp.NewHandler(telemetry.InstrumentRoute(pattern, h), pattern))
	}
	route("POST /v1/notifications", auth(http.HandlerFunc(s.createNotification)))
	route("GET /v1/notifications/{id}", auth(http.HandlerFunc(s.getNotification)))
	mux.HandleFunc("GET /healthz", s.healthz)
	mux.HandleFunc("GET /readyz", s.readyz)
	mux.Handle("GET /metrics", promhttp.Handler())
	return mux
}
