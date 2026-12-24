-- The look for ready threads takes a few tenants, and of each the threads that
-- have been ready longest. So it goes from tenant to tenant in the order of
-- their hashes, and reads no more than it returns.
DROP INDEX threads_ready;
CREATE INDEX threads_runnable ON threads (runtime, hashtextextended(tenant, 0), tenant, ready_at)
    WHERE ready_at IS NOT NULL AND owner IS NULL AND NOT settle;

-- Names the last time that the deletion was handed out. Only a confirmation
-- that has it counts.
ALTER TABLE deletions ADD COLUMN take text;
