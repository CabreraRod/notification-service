package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"notification-service/internal/kafka"
	"notification-service/internal/message"
	"notification-service/internal/outbox"
)

// Store reads and writes notifications in Postgres.
type Store struct {
	pool *pgxpool.Pool
}

// New returns a Store backed by pool.
func New(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

// Ping checks that the database is reachable.
func (s *Store) Ping(ctx context.Context) error { return s.pool.Ping(ctx) }

const notificationColumns = `id, idempotency_key, request_hash, channel, recipient, payload,
	status, attempt_count, created_at, updated_at`

func scanNotification(row pgx.Row) (Notification, error) {
	var n Notification
	err := row.Scan(&n.ID, &n.IdempotencyKey, &n.RequestHash, &n.Channel, &n.Recipient, &n.Payload,
		&n.Status, &n.AttemptCount, &n.CreatedAt, &n.UpdatedAt)
	return n, err
}

// Create stores a new notification and its first dispatch message in the
// outbox, atomically. It is idempotent on in.IdempotencyKey:
//
//   - new key: inserts both rows and returns created=true.
//   - known key, same RequestHash: returns the stored notification, created=false.
//   - known key, different RequestHash: returns ErrIdempotencyConflict.
//
// Concurrent calls with the same key are safe: the second INSERT blocks on the
// unique index until the first transaction commits, then ON CONFLICT DO NOTHING
// makes it fall through to reading the winner's row.
func (s *Store) Create(ctx context.Context, in NewNotification) (n Notification, created bool, err error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return Notification{}, false, fmt.Errorf("create: begin: %w", err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck // no-op after commit

	n, err = scanNotification(tx.QueryRow(ctx, `
		INSERT INTO notifications (id, idempotency_key, request_hash, channel, recipient, payload, status)
		VALUES ($1, $2, $3, $4, $5, $6, 'accepted')
		ON CONFLICT (idempotency_key) DO NOTHING
		RETURNING `+notificationColumns,
		uuid.New(), in.IdempotencyKey, in.RequestHash, in.Channel, in.Recipient, in.Payload))

	switch {
	case err == nil:
		// We inserted it: queue the first delivery attempt in the same transaction.
		entry := outbox.Entry{
			NotificationID: n.ID,
			Topic:          kafka.TopicDispatch,
			Payload:        message.Message{NotificationID: n.ID, Attempt: 1}.Encode(),
			Headers:        in.TraceHeaders,
		}
		if err := outbox.Enqueue(ctx, tx, entry); err != nil {
			return Notification{}, false, fmt.Errorf("create: %w", err)
		}
		if err := tx.Commit(ctx); err != nil {
			return Notification{}, false, fmt.Errorf("create: commit: %w", err)
		}
		return n, true, nil

	case errors.Is(err, pgx.ErrNoRows):
		// The key already exists: this is a retry of an earlier request.
		existing, err := scanNotification(tx.QueryRow(ctx,
			`SELECT `+notificationColumns+` FROM notifications WHERE idempotency_key = $1`, in.IdempotencyKey))
		if err != nil {
			return Notification{}, false, fmt.Errorf("create: load existing: %w", err)
		}
		if existing.RequestHash != in.RequestHash {
			return Notification{}, false, ErrIdempotencyConflict
		}
		return existing, false, nil

	default:
		return Notification{}, false, fmt.Errorf("create: insert: %w", err)
	}
}

// Get returns a notification and its delivery attempts ordered by attempt.
func (s *Store) Get(ctx context.Context, id uuid.UUID) (Notification, []Attempt, error) {
	n, err := scanNotification(s.pool.QueryRow(ctx,
		`SELECT `+notificationColumns+` FROM notifications WHERE id = $1`, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return Notification{}, nil, ErrNotFound
	}
	if err != nil {
		return Notification{}, nil, fmt.Errorf("get: %w", err)
	}

	rows, err := s.pool.Query(ctx, `
		SELECT attempt, result, http_status, error, duration_ms, created_at
		FROM delivery_attempts WHERE notification_id = $1 ORDER BY attempt, id`, id)
	if err != nil {
		return Notification{}, nil, fmt.Errorf("get attempts: %w", err)
	}
	attempts, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (Attempt, error) {
		var a Attempt
		err := r.Scan(&a.Attempt, &a.Result, &a.HTTPStatus, &a.Error, &a.DurationMS, &a.CreatedAt)
		return a, err
	})
	if err != nil {
		return Notification{}, nil, fmt.Errorf("get attempts: %w", err)
	}
	return n, attempts, nil
}
