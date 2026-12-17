CREATE TABLE orders (
    id               uuid PRIMARY KEY,
    customer_id      text        NOT NULL,
    status           text        NOT NULL,
    currency         text        NOT NULL DEFAULT 'USD',
    total_cents      bigint,
    shipping_address jsonb       NOT NULL,
    idempotency_key  text        NOT NULL,
    request_hash     text        NOT NULL,
    failure_reason   text,
    created_at       timestamptz NOT NULL DEFAULT now(),
    updated_at       timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT orders_idempotency_key_uq UNIQUE (idempotency_key)
);
CREATE INDEX orders_created_at_idx ON orders (created_at DESC);

CREATE TABLE order_items (
    id               bigserial PRIMARY KEY,
    order_id         uuid    NOT NULL REFERENCES orders (id) ON DELETE CASCADE,
    sku              text    NOT NULL,
    quantity         integer NOT NULL CHECK (quantity > 0),
    unit_price_cents bigint,
    CONSTRAINT order_items_sku_uq UNIQUE (order_id, sku)
);

-- One row per order: where the saga is and when the orchestrator stops waiting.
CREATE TABLE sagas (
    order_id              uuid PRIMARY KEY REFERENCES orders (id) ON DELETE CASCADE,
    state                 text        NOT NULL,
    deadline_at           timestamptz,
    compensation_attempts integer     NOT NULL DEFAULT 0,
    payment_id            text,
    shipment_id           text,
    tracking_number       text,
    started_at            timestamptz NOT NULL DEFAULT now(),
    finished_at           timestamptz,
    updated_at            timestamptz NOT NULL DEFAULT now()
);
-- The timeout sweeper only looks at running sagas.
CREATE INDEX sagas_deadline_idx ON sagas (deadline_at) WHERE deadline_at IS NOT NULL;

-- Append-only timeline of everything the orchestrator saw and did (powers the dashboard).
CREATE TABLE saga_log (
    id        bigserial PRIMARY KEY,
    order_id  uuid        NOT NULL REFERENCES orders (id) ON DELETE CASCADE,
    at        timestamptz NOT NULL DEFAULT now(),
    kind      text        NOT NULL,  -- command | reply | event | state | timeout | ignored
    name      text        NOT NULL,
    state     text        NOT NULL,
    detail    jsonb       NOT NULL DEFAULT '{}'::jsonb
);
CREATE INDEX saga_log_order_idx ON saga_log (order_id, id);
