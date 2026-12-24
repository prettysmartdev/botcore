-- Feeds: the log across threads, in an order that skips nothing.

-- Names the cluster that the database is in, or gives an empty text where that
-- can't be read. It runs as the role that made it, so all roles get the same.
CREATE FUNCTION botcore_cluster() RETURNS text
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $$
BEGIN
    IF has_function_privilege('pg_control_system()', 'execute') THEN
        RETURN (SELECT system_identifier::text FROM pg_control_system());
    END IF;
    RETURN '';
END $$;

-- One row: what every reader and writer of the feed agrees on.
CREATE TABLE feed (
    one        boolean PRIMARY KEY DEFAULT true CHECK (one),
    -- Every cursor starts with this. It is raised when old cursors may no
    -- longer be trusted. It starts at the time in seconds and is raised at
    -- least to that, so that a database which was restored from an old copy
    -- doesn't use a number again.
    generation bigint NOT NULL,
    -- Added to transaction ids to make positions. A dump that is restored into
    -- another cluster holds positions from the old one, and transaction ids
    -- start again. Raising the generation sets this so that they go on.
    pos_offset bigint NOT NULL DEFAULT 0,
    -- The cluster whose transaction ids the positions are made of. In another
    -- one, feeds can't be read until the generation is raised.
    cluster    text NOT NULL,
    -- How many deletes there were, so that whoever keeps events in memory
    -- learns of the next one.
    deletes    bigint NOT NULL DEFAULT 0
);
INSERT INTO feed (generation, cluster) VALUES (extract(epoch FROM clock_timestamp())::bigint, botcore_cluster());

-- One row for each tenant that submits. Every submit that counts the tenant's
-- turns changes it first, so they come one after the other, and one whose
-- snapshot is older than the last of them fails instead of counting wrong.
CREATE TABLE tenant_submits (
    tenant text PRIMARY KEY,
    n      bigint NOT NULL DEFAULT 1
);

-- The position of an event is the id of the transaction that stored it, or the
-- position of the event before it in the thread's log if that is higher: a
-- transaction can get its id first and the thread's lock second. So positions
-- never fall within a thread. What is there already comes before the rest.
ALTER TABLE events
    ADD COLUMN pos    bigint NOT NULL DEFAULT 0,
    -- The thread's, so that a feed of one tenant can be read in feed order.
    ADD COLUMN tenant text;
UPDATE events e SET tenant = t.tenant FROM threads t WHERE t.id = e.thread_id;
ALTER TABLE events
    ALTER COLUMN pos DROP DEFAULT,
    ALTER COLUMN tenant SET NOT NULL;
CREATE INDEX events_feed ON events (pos, thread_id, seq);
CREATE INDEX events_tenant_feed ON events (tenant, pos, thread_id, seq);

-- The position of the thread's last event.
ALTER TABLE threads ADD COLUMN log_pos bigint NOT NULL DEFAULT 0;

-- How many bytes of text the step has stored in this attempt.
ALTER TABLE steps ADD COLUMN text_end bigint NOT NULL DEFAULT 0;
