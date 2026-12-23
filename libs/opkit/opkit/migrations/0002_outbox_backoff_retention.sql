-- A row that keeps failing to publish waits longer each time instead of being retried
-- on every poll (and it no longer blocks the rest of the batch).
ALTER TABLE outbox ADD COLUMN IF NOT EXISTS next_attempt_at timestamptz;

-- The purge deletes published rows by age; without this it scans the whole table.
CREATE INDEX IF NOT EXISTS outbox_published_idx
    ON outbox (published_at) WHERE published_at IS NOT NULL;

-- The inbox is pruned by age too (long after any redelivery could still arrive).
CREATE INDEX IF NOT EXISTS inbox_processed_idx ON inbox (processed_at);
