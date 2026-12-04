package api

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/google/uuid"

	"notification-service/internal/store"
	"notification-service/internal/telemetry"
)

type createResponse struct {
	ID     uuid.UUID    `json:"id"`
	Status store.Status `json:"status"`
}

func (s *server) createNotification(w http.ResponseWriter, r *http.Request) {
	key := r.Header.Get("Idempotency-Key")
	if err := ValidateIdempotencyKey(key); err != nil {
		writeValidationError(w, err)
		return
	}

	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			writeError(w, http.StatusRequestEntityTooLarge, "body", "request body exceeds 1 MiB")
			return
		}
		writeError(w, http.StatusBadRequest, "body", "could not read request body")
		return
	}

	req, err := ParseCreateRequest(body)
	if err != nil {
		writeValidationError(w, err)
		return
	}
	hash, err := req.Hash()
	if err != nil {
		writeValidationError(w, err)
		return
	}

	n, created, err := s.store.Create(r.Context(), store.NewNotification{
		IdempotencyKey: key,
		RequestHash:    hash,
		Channel:        store.Channel(req.Channel),
		Recipient:      req.Recipient,
		Payload:        req.Payload,
		// Stored on the outbox row so the relay and worker continue this trace.
		TraceHeaders: telemetry.InjectMap(r.Context()),
	})
	switch {
	case errors.Is(err, store.ErrIdempotencyConflict):
		writeError(w, http.StatusUnprocessableEntity, "Idempotency-Key",
			"this key was already used with a different request body")
		return
	case err != nil:
		s.logger.ErrorContext(r.Context(), "create notification failed", "error", err)
		writeError(w, http.StatusInternalServerError, "", "internal error")
		return
	}

	resp := createResponse{ID: n.ID, Status: n.Status}
	if !created {
		// A retry of a request we already accepted: same id, current status.
		w.Header().Set("Idempotent-Replayed", "true")
		writeJSON(w, http.StatusOK, resp)
		return
	}
	telemetry.AcceptedTotal.WithLabelValues(string(n.Channel)).Inc()
	s.logger.InfoContext(r.Context(), "notification accepted",
		"notification_id", n.ID, "channel", n.Channel)
	writeJSON(w, http.StatusAccepted, resp)
}

type attemptResponse struct {
	Attempt    int       `json:"attempt"`
	Result     string    `json:"result"`
	HTTPStatus *int      `json:"http_status"`
	Error      *string   `json:"error"`
	DurationMS int       `json:"duration_ms"`
	CreatedAt  time.Time `json:"created_at"`
}

type notificationResponse struct {
	ID           uuid.UUID         `json:"id"`
	Channel      store.Channel     `json:"channel"`
	Recipient    string            `json:"recipient"`
	Status       store.Status      `json:"status"`
	AttemptCount int               `json:"attempt_count"`
	CreatedAt    time.Time         `json:"created_at"`
	UpdatedAt    time.Time         `json:"updated_at"`
	Attempts     []attemptResponse `json:"attempts"`
}

func (s *server) getNotification(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "id", "must be a UUID")
		return
	}
	n, attempts, err := s.store.Get(r.Context(), id)
	switch {
	case errors.Is(err, store.ErrNotFound):
		writeError(w, http.StatusNotFound, "", "notification not found")
		return
	case err != nil:
		s.logger.ErrorContext(r.Context(), "get notification failed", "notification_id", id, "error", err)
		writeError(w, http.StatusInternalServerError, "", "internal error")
		return
	}

	resp := notificationResponse{
		ID: n.ID, Channel: n.Channel, Recipient: n.Recipient, Status: n.Status,
		AttemptCount: n.AttemptCount, CreatedAt: n.CreatedAt, UpdatedAt: n.UpdatedAt,
		Attempts: make([]attemptResponse, 0, len(attempts)),
	}
	for _, a := range attempts {
		resp.Attempts = append(resp.Attempts, attemptResponse{
			Attempt: a.Attempt, Result: a.Result, HTTPStatus: a.HTTPStatus,
			Error: a.Error, DurationMS: a.DurationMS, CreatedAt: a.CreatedAt,
		})
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *server) healthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *server) readyz(w http.ResponseWriter, r *http.Request) {
	if err := s.store.Ping(r.Context()); err != nil {
		s.logger.WarnContext(r.Context(), "readiness check failed", "error", err)
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "unavailable"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

type errorResponse struct {
	Error string `json:"error"`
	Field string `json:"field,omitempty"`
}

func writeValidationError(w http.ResponseWriter, err error) {
	var verr *ValidationError
	if errors.As(err, &verr) {
		writeError(w, http.StatusBadRequest, verr.Field, verr.Msg)
		return
	}
	writeError(w, http.StatusBadRequest, "", err.Error())
}

func writeError(w http.ResponseWriter, status int, field, msg string) {
	writeJSON(w, status, errorResponse{Error: msg, Field: field})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v) // client went away; nothing useful to do
}
