-- The outbox is delivered now.

-- A job that was committed is sent, even if its thread is deleted first.
ALTER TABLE outbox DROP CONSTRAINT outbox_thread_id_fkey;
DROP INDEX outbox_thread;

ALTER TABLE outbox
    -- The job's id, the same on every delivery.
    ADD COLUMN job_id     uuid NOT NULL DEFAULT gen_random_uuid() UNIQUE,
    -- How many times an instance took the job to send it.
    ADD COLUMN attempts   integer NOT NULL DEFAULT 0,
    -- Nobody else takes the job before this time. Null until it was taken.
    ADD COLUMN sent_until timestamptz;
CREATE INDEX outbox_queue ON outbox (queue, id);
