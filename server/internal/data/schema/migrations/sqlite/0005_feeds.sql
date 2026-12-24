-- Feeds: the log across threads. The Postgres migration says what the columns
-- mean. Here an event's row_id is its position, so there is nothing to add to
-- it.

CREATE TABLE feed (
    one        INTEGER PRIMARY KEY DEFAULT 1 CHECK (one = 1),
    generation INTEGER NOT NULL,
    deletes    INTEGER NOT NULL DEFAULT 0
) STRICT;
INSERT INTO feed (generation) VALUES (CAST(strftime('%s', 'now') AS INTEGER));

ALTER TABLE events ADD COLUMN tenant TEXT NOT NULL DEFAULT '';
UPDATE events SET tenant = (SELECT tenant FROM threads WHERE id = events.thread_id);
CREATE INDEX events_tenant_feed ON events (tenant, row_id);

ALTER TABLE steps ADD COLUMN text_end INTEGER NOT NULL DEFAULT 0;
