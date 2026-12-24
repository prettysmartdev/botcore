-- The look for ready threads goes from tenant to tenant and reads no more than
-- it returns.
DROP INDEX threads_ready;
CREATE INDEX threads_runnable ON threads (runtime, tenant, ready_at)
    WHERE ready_at IS NOT NULL AND owner IS NULL AND NOT settle;

-- Names the last time that the deletion was handed out. Only a confirmation
-- that has it counts.
ALTER TABLE deletions ADD COLUMN take TEXT;
-- How often it was handed out. Each time it is left alone for longer.
ALTER TABLE deletions ADD COLUMN takes INTEGER NOT NULL DEFAULT 0;

-- What became no turn of its own is forgotten after a while, also that of
-- threads that live on.
DROP INDEX inbox_refused;
CREATE INDEX inbox_old ON inbox (decided_at) WHERE decided_at IS NOT NULL;

-- A generation is the time in seconds above 31 random bits now, so that no two
-- histories of a database give out the same one.
UPDATE feed SET generation = max(generation, CAST(strftime('%s', 'now') AS INTEGER) << 31) + 1 + (random() & 2147483647);

-- Which file the generation belongs to. In a copy that took its place, it is
-- raised.
ALTER TABLE feed ADD COLUMN file TEXT;
