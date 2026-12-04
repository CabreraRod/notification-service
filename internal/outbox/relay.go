package outbox

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"notification-service/internal/telemetry"
)

// Record is one message for the broker.
type Record struct {
	Topic   string
	Key     []byte
	Value   []byte
	Headers map[string]string
}

// Publisher sends records and returns only after the broker acknowledged all
// of them, or an error if any record was not acknowledged.
type Publisher interface {
	Publish(ctx context.Context, recs []Record) error
}

// Relay moves outbox rows to the broker.
//
// Guarantee: a row is marked published only after the broker acked it, so a
// row is never lost. The price is at-least-once: if the relay dies after the
// ack but before its UPDATE commits, the batch is published again on the next
// run. Consumers dedupe (see internal/dispatch).
type Relay struct {
	pool      *pgxpool.Pool
	pub       Publisher
	batchSize int
	logger    *slog.Logger
}

// NewRelay returns a relay that publishes up to batchSize rows per batch.
func NewRelay(pool *pgxpool.Pool, pub Publisher, batchSize int, logger *slog.Logger) *Relay {
	return &Relay{pool: pool, pub: pub, batchSize: batchSize, logger: logger}
}

// PublishBatch publishes one batch of unpublished rows and returns how many
// it published.
//
// The rows stay locked (FOR UPDATE) for the whole transaction, and SKIP
// LOCKED makes other relay instances pass over them instead of waiting, so
// several relays can run side by side without publishing the same row at the
// same time.
func (r *Relay) PublishBatch(ctx context.Context) (int, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("relay: begin: %w", err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck // no-op after commit

	// 1. Claim the oldest unpublished rows that no other relay holds.
	rows, err := tx.Query(ctx, `
		SELECT id, notification_id, topic, payload, headers
		FROM outbox
		WHERE published_at IS NULL
		ORDER BY id
		LIMIT $1
		FOR UPDATE SKIP LOCKED`, r.batchSize)
	if err != nil {
		return 0, fmt.Errorf("relay: claim: %w", err)
	}
	var (
		ids   []int64
		recs  []Record
		spans []trace.Span
	)
	for rows.Next() {
		var (
			id      int64
			notifID uuid.UUID
			rec     Record
		)
		if err := rows.Scan(&id, &notifID, &rec.Topic, &rec.Value, &rec.Headers); err != nil {
			rows.Close()
			endSpans(spans, err)
			return 0, fmt.Errorf("relay: scan: %w", err)
		}
		// Keying by notification id keeps one notification's messages on one partition.
		rec.Key = []byte(notifID.String())
		var span trace.Span
		rec.Headers, span = startPublishSpan(ctx, notifID.String(), rec)
		spans = append(spans, span)
		ids = append(ids, id)
		recs = append(recs, rec)
	}
	if err := rows.Err(); err != nil {
		endSpans(spans, err)
		return 0, fmt.Errorf("relay: claim: %w", err)
	}
	if len(recs) == 0 {
		return 0, nil
	}

	// 2. Publish and wait for the broker to ack every record. On failure we
	//    roll back: the rows stay unpublished and the next batch retries them.
	err = r.pub.Publish(ctx, recs)
	endSpans(spans, err)
	if err != nil {
		return 0, fmt.Errorf("relay: publish %d records: %w", len(recs), err)
	}

	// 3. Only now mark them published. A crash between step 2 and this commit
	//    republishes the batch: the expected, harmless duplicate.
	if _, err := tx.Exec(ctx, `UPDATE outbox SET published_at = now() WHERE id = ANY($1)`, ids); err != nil {
		return 0, fmt.Errorf("relay: mark published: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("relay: commit: %w", err)
	}
	return len(recs), nil
}

// Run publishes batches until ctx is cancelled. It goes straight to the next
// batch while there is a backlog and sleeps pollInterval only when the outbox
// is empty or the last batch failed.
func (r *Relay) Run(ctx context.Context, pollInterval time.Duration) error {
	for {
		n, err := r.PublishBatch(ctx)
		if err != nil && ctx.Err() == nil {
			r.logger.ErrorContext(ctx, "publish batch failed", "error", err)
		}
		if n > 0 && err == nil {
			r.logger.DebugContext(ctx, "published batch", "count", n)
			continue
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(pollInterval):
		}
	}
}

// Cleanup deletes rows published more than retention ago and returns how many
// it deleted. Unpublished rows are never deleted.
func (r *Relay) Cleanup(ctx context.Context, retention time.Duration) (int64, error) {
	tag, err := r.pool.Exec(ctx,
		`DELETE FROM outbox WHERE published_at IS NOT NULL AND published_at < now() - $1::interval`,
		retention)
	if err != nil {
		return 0, fmt.Errorf("relay: cleanup: %w", err)
	}
	return tag.RowsAffected(), nil
}

// RunCleanup calls Cleanup every interval until ctx is cancelled.
func (r *Relay) RunCleanup(ctx context.Context, interval, retention time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			n, err := r.Cleanup(ctx, retention)
			if err != nil {
				r.logger.ErrorContext(ctx, "outbox cleanup failed", "error", err)
			} else if n > 0 {
				r.logger.InfoContext(ctx, "outbox cleanup", "deleted", n)
			}
		}
	}
}

// startPublishSpan continues the trace stored with the outbox row (the API
// request) with a producer span, and returns the record headers carrying that
// span's context, so the worker's span becomes its child.
func startPublishSpan(ctx context.Context, notificationID string, rec Record) (map[string]string, trace.Span) {
	ctx = telemetry.ExtractMap(ctx, rec.Headers)
	ctx, span := otel.Tracer(telemetry.TracerName).Start(ctx, "outbox.publish",
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(
			attribute.String("notification.id", notificationID),
			attribute.String("messaging.destination.name", rec.Topic),
		))
	headers := make(map[string]string, len(rec.Headers)+2)
	for k, v := range rec.Headers {
		headers[k] = v
	}
	for k, v := range telemetry.InjectMap(ctx) {
		headers[k] = v
	}
	return headers, span
}

func endSpans(spans []trace.Span, err error) {
	for _, s := range spans {
		if err != nil {
			s.RecordError(err)
			s.SetStatus(codes.Error, "publish failed")
		}
		s.End()
	}
}
