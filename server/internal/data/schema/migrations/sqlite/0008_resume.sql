-- The Postgres migration says what the column means.
ALTER TABLE turns ADD COLUMN resume INTEGER NOT NULL DEFAULT 0;
UPDATE turns SET resume = 1 WHERE status = 'parked'
    AND thread_id IN (SELECT id FROM threads WHERE ready_at IS NOT NULL);
