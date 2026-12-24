-- The look for ready threads goes from tenant to tenant and reads no more than
-- it returns.
DROP INDEX threads_ready;
CREATE INDEX threads_runnable ON threads (runtime, tenant, ready_at)
    WHERE ready_at IS NOT NULL AND owner IS NULL AND NOT settle;

-- Names the last time that the deletion was handed out. Only a confirmation
-- that has it counts.
ALTER TABLE deletions ADD COLUMN take TEXT;

-- What became no turn of its own is forgotten after a while, also that of
-- threads that live on.
DROP INDEX inbox_refused;
CREATE INDEX inbox_old ON inbox (decided_at) WHERE decided_at IS NOT NULL;
