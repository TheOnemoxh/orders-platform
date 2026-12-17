-- One shipment per order. CANCELLED rows are tombstones that block a late schedule.
CREATE TABLE shipments (
    order_id        uuid PRIMARY KEY,
    shipment_id     text        NOT NULL UNIQUE,
    status          text        NOT NULL,  -- SCHEDULED | FAILED | CANCELLED
    carrier         text,
    tracking_number text,
    eta             date,
    address         jsonb,
    reason          text,
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE chaos (
    id         integer PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    latency_ms integer NOT NULL DEFAULT 0 CHECK (latency_ms BETWEEN 0 AND 60000),
    fail_all   boolean NOT NULL DEFAULT false
);
INSERT INTO chaos (id) VALUES (1);
