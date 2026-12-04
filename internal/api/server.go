// Package api is the HTTP front door: it validates requests and turns them
// into notification + outbox rows through NotificationStore.
package api

import (
	"context"
	"log/slog"
	"net/http"

	"github.com/google/uuid"

	"notification-service/internal/store"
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
	mux.Handle("POST /v1/notifications", auth(http.HandlerFunc(s.createNotification)))
	mux.Handle("GET /v1/notifications/{id}", auth(http.HandlerFunc(s.getNotification)))
	mux.HandleFunc("GET /healthz", s.healthz)
	mux.HandleFunc("GET /readyz", s.readyz)
	return mux
}
