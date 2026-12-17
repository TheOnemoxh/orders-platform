-- One payment per order. REFUNDED and VOIDED rows are tombstones: a charge that arrives
-- after its compensation is declined instead of taking the customer's money.
CREATE TABLE payments (
    order_id     uuid PRIMARY KEY,
    payment_id   text        NOT NULL UNIQUE,
    customer_id  text,
    amount_cents bigint,
    currency     text,
    status       text        NOT NULL,  -- CHARGED | DECLINED | REFUNDED | VOIDED
    reason       text,
    created_at   timestamptz NOT NULL DEFAULT now(),
    updated_at   timestamptz NOT NULL DEFAULT now()
);

-- Fault injection for demos and chaos tests. Shared by every replica through the DB.
CREATE TABLE chaos (
    id           integer PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    failure_rate double precision NOT NULL DEFAULT 0 CHECK (failure_rate BETWEEN 0 AND 1),
    latency_ms   integer          NOT NULL DEFAULT 0 CHECK (latency_ms BETWEEN 0 AND 60000),
    decline_all  boolean          NOT NULL DEFAULT false
);
INSERT INTO chaos (id) VALUES (1);
