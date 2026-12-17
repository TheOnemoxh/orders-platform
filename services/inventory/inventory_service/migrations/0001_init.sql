CREATE TABLE products (
    sku           text PRIMARY KEY,
    name          text        NOT NULL,
    price_cents   bigint      NOT NULL CHECK (price_cents > 0),
    stock_on_hand integer     NOT NULL CHECK (stock_on_hand >= 0),
    reserved      integer     NOT NULL DEFAULT 0 CHECK (reserved >= 0),
    version       integer     NOT NULL DEFAULT 1,
    updated_at    timestamptz NOT NULL DEFAULT now(),
    -- The database itself refuses to oversell, whatever the application does.
    CONSTRAINT products_not_oversold CHECK (reserved <= stock_on_hand)
);

-- One row per order. RELEASED/REJECTED rows double as tombstones: a reservation that
-- arrives after its compensation is refused instead of locking stock forever.
CREATE TABLE reservations (
    order_id    uuid PRIMARY KEY,
    status      text        NOT NULL,  -- RESERVED | COMMITTED | RELEASED | REJECTED
    items       jsonb       NOT NULL DEFAULT '[]'::jsonb,
    total_cents bigint,
    reason      text,
    created_at  timestamptz NOT NULL DEFAULT now(),
    updated_at  timestamptz NOT NULL DEFAULT now()
);

INSERT INTO products (sku, name, price_cents, stock_on_hand) VALUES
    ('KB-MECH-01',  'Mechanical keyboard',        8900,  120),
    ('MS-ERGO-02',  'Ergonomic mouse',            4500,  200),
    ('MN-27-4K',    '27" 4K monitor',            32900,   40),
    ('HD-NC-700',   'Noise-cancelling headphones',19900,   60),
    ('CAM-HD-01',   '1080p webcam',               5900,  150),
    ('DSK-STAND',   'Standing desk',             45900,   15),
    ('CHR-ERGO-01', 'Ergonomic chair',            38900,   10),
    ('GPU-RTX-LTD', 'Limited edition GPU',      149900,    3);
