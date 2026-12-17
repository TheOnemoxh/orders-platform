CREATE TABLE notifications (
    id          bigserial PRIMARY KEY,
    order_id    uuid        NOT NULL,
    customer_id text,
    channel     text        NOT NULL,  -- email | ops
    template    text        NOT NULL,
    subject     text        NOT NULL,
    body        text        NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now(),
    -- Semantic idempotency on top of the inbox: one email per order and template, even if
    -- the same business event were ever published twice with different message ids.
    CONSTRAINT notifications_once UNIQUE (order_id, template)
);
CREATE INDEX notifications_created_idx ON notifications (created_at DESC);
