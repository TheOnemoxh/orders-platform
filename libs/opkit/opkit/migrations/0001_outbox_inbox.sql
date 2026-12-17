-- Transactional outbox: rows are written in the same transaction as the business change
-- and published to RabbitMQ afterwards by the relay.
CREATE TABLE IF NOT EXISTS outbox (
    id            uuid PRIMARY KEY,
    routing_key   text        NOT NULL,
    message       jsonb       NOT NULL,
    created_at    timestamptz NOT NULL DEFAULT now(),
    published_at  timestamptz,
    attempts      integer     NOT NULL DEFAULT 0,
    last_error    text
);

-- The relay only ever scans unpublished rows, so keep that index tiny.
CREATE INDEX IF NOT EXISTS outbox_unpublished_idx
    ON outbox (created_at) WHERE published_at IS NULL;

-- Inbox: one row per (message, consumer) that has been fully processed. The primary key
-- turns a redelivered message into a no-op inside the same transaction as its effect.
CREATE TABLE IF NOT EXISTS inbox (
    message_id    uuid        NOT NULL,
    consumer      text        NOT NULL,
    message_type  text        NOT NULL,
    processed_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (message_id, consumer)
);
