package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// ClaimAttempt is the worker's idempotency guard. It atomically moves the
// notification to 'delivering' for attempt number `attempt`, but only if the
// notification is in a state where that attempt is the next one to make:
//
//   - accepted/retrying with attempt_count = attempt-1: the normal case.
//   - delivering with attempt_count = attempt: the same attempt is being
//     re-run because a worker died mid-attempt (its offset was never
//     committed, so Kafka redelivered the message).
//
// Anything else — already delivered or dead, or a stale duplicate of an
// earlier attempt — returns ok=false and the caller skips the message.
// Because this is one conditional UPDATE, two workers racing on the same
// message cannot both claim it from accepted/retrying.
func (s *Store) ClaimAttempt(ctx context.Context, id uuid.UUID, attempt int) (n Notification, ok bool, err error) {
	n, err = scanNotification(s.pool.QueryRow(ctx, `
		UPDATE notifications
		SET status = 'delivering', attempt_count = $2, updated_at = now()
		WHERE id = $1
		  AND (   (status IN ('accepted', 'retrying') AND attempt_count = $2 - 1)
		       OR (status = 'delivering'              AND attempt_count = $2))
		RETURNING `+notificationColumns, id, attempt))
	if errors.Is(err, pgx.ErrNoRows) {
		return Notification{}, false, nil
	}
	if err != nil {
		return Notification{}, false, fmt.Errorf("claim attempt: %w", err)
	}
	return n, true, nil
}

// AttemptRecord is the outcome of one delivery attempt, for CompleteAttempt.
type AttemptRecord struct {
	NotificationID uuid.UUID
	Attempt        int
	Result         string // success | retryable_error | permanent_error
	HTTPStatus     *int
	Error          *string
	Duration       time.Duration
}

// CompleteAttempt records an attempt and moves the notification to next
// (delivered, retrying or dead), in one transaction.
//
// The status update only applies while the notification is still
// 'delivering' this same attempt. If another worker already moved it on,
// the attempt row is still written (the delivery really happened) but the
// status is left alone, and applied is false: the caller must not count a
// status change that did not happen.
func (s *Store) CompleteAttempt(ctx context.Context, rec AttemptRecord, next Status) (applied bool, err error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return false, fmt.Errorf("complete attempt: begin: %w", err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck // no-op after commit

	_, err = tx.Exec(ctx, `
		INSERT INTO delivery_attempts (notification_id, attempt, result, http_status, error, duration_ms)
		VALUES ($1, $2, $3, $4, $5, $6)`,
		rec.NotificationID, rec.Attempt, rec.Result, rec.HTTPStatus, rec.Error, rec.Duration.Milliseconds())
	if err != nil {
		return false, fmt.Errorf("complete attempt: insert: %w", err)
	}
	tag, err := tx.Exec(ctx, `
		UPDATE notifications SET status = $3, updated_at = now()
		WHERE id = $1 AND status = 'delivering' AND attempt_count = $2`,
		rec.NotificationID, rec.Attempt, next)
	if err != nil {
		return false, fmt.Errorf("complete attempt: update: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("complete attempt: commit: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}
