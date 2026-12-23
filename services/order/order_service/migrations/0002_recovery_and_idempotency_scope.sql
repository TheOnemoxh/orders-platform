-- Where a saga stopped when it gave up and asked for a person (REQUIRES_ATTENTION), so a
-- late reply or an operator can resume the compensation from that exact step.
ALTER TABLE sagas ADD COLUMN stuck_in text;
CREATE INDEX sagas_attention_idx ON sagas (updated_at) WHERE state = 'REQUIRES_ATTENTION';

-- Idempotency keys belong to a customer: two customers may pick the same key.
ALTER TABLE orders DROP CONSTRAINT orders_idempotency_key_uq;
ALTER TABLE orders ADD CONSTRAINT orders_customer_idempotency_uq
    UNIQUE (customer_id, idempotency_key);

-- Retention deletes finished orders by age.
CREATE INDEX sagas_finished_idx ON sagas (finished_at) WHERE finished_at IS NOT NULL;
