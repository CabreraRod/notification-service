-- One row per accepted notification. idempotency_key makes POST retries safe;
-- request_hash detects a key reused with a different body.
CREATE TABLE notifications (
    id              uuid        PRIMARY KEY,
    idempotency_key text        NOT NULL UNIQUE,
    request_hash    text        NOT NULL,
    channel         text        NOT NULL CHECK (channel IN ('webhook', 'email')),
    recipient       text        NOT NULL,
    payload         jsonb       NOT NULL,
    status          text        NOT NULL CHECK (status IN ('accepted', 'delivering', 'retrying', 'delivered', 'dead')),
    attempt_count   int         NOT NULL DEFAULT 0,
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now()
);

-- Transactional outbox: written in the same transaction as the notification,
-- published to Kafka by the relay, which sets published_at after the broker ack.
CREATE TABLE outbox (
    id              bigserial   PRIMARY KEY,
    notification_id uuid        NOT NULL REFERENCES notifications (id),
    topic           text        NOT NULL,
    payload         jsonb       NOT NULL,
    headers         jsonb       NOT NULL DEFAULT '{}',
    created_at      timestamptz NOT NULL DEFAULT now(),
    published_at    timestamptz NULL
);

-- The relay only ever scans unpublished rows; keep that scan small.
CREATE INDEX outbox_unpublished_idx ON outbox (id) WHERE published_at IS NULL;

CREATE TABLE delivery_attempts (
    id              bigserial   PRIMARY KEY,
    notification_id uuid        NOT NULL REFERENCES notifications (id),
    attempt         int         NOT NULL,
    result          text        NOT NULL CHECK (result IN ('success', 'retryable_error', 'permanent_error')),
    http_status     int         NULL,
    error           text        NULL,
    duration_ms     int         NOT NULL,
    created_at      timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX delivery_attempts_notification_idx ON delivery_attempts (notification_id, attempt);
