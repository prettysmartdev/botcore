-- The look for ready threads takes a few tenants, and of each the threads that
-- have been ready longest. So it goes from tenant to tenant in the order of
-- their hashes, and reads no more than it returns.
DROP INDEX threads_ready;
CREATE INDEX threads_runnable ON threads (runtime, hashtextextended(tenant, 0), tenant, ready_at)
    WHERE ready_at IS NOT NULL AND owner IS NULL AND NOT settle;

-- Names the last time that the deletion was handed out. Only a confirmation
-- that has it counts.
ALTER TABLE deletions ADD COLUMN take text;
-- How often it was handed out. Each time it is left alone for longer.
ALTER TABLE deletions ADD COLUMN takes integer NOT NULL DEFAULT 0;

-- What became no turn of its own is forgotten after a while, also that of
-- threads that live on.
DROP INDEX inbox_refused;
CREATE INDEX inbox_old ON inbox (decided_at) WHERE decided_at IS NOT NULL;

-- A generation is the time in seconds above 31 random bits now, so that no two
-- histories of a database give out the same one.
UPDATE feed SET generation = greatest(generation, extract(epoch FROM clock_timestamp())::bigint << 31) + 1 + floor(random() * 2147483647)::bigint;
