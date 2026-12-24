-- The outbox is delivered now. The Postgres migration says what the columns
-- mean. SQLite can't drop a foreign key, so the table is made again.

CREATE TABLE outbox_new (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    job_id     TEXT NOT NULL UNIQUE,
    thread_id  TEXT NOT NULL,
    turn_id    TEXT,
    queue      TEXT NOT NULL,
    kind       TEXT NOT NULL,
    data       TEXT,
    created_at INTEGER NOT NULL,
    attempts   INTEGER NOT NULL DEFAULT 0,
    sent_until INTEGER
) STRICT;
-- The ids are UUIDs, version 4.
INSERT INTO outbox_new (id, job_id, thread_id, turn_id, queue, kind, data, created_at)
    SELECT id, substr(h, 1, 8) || '-' || substr(h, 9, 4) || '-4' || substr(h, 14, 3) || '-a' || substr(h, 18, 3) || '-' || substr(h, 21),
        thread_id, turn_id, queue, kind, data, created_at
    FROM (SELECT *, lower(hex(randomblob(16))) AS h FROM outbox);
DROP TABLE outbox;
ALTER TABLE outbox_new RENAME TO outbox;
CREATE INDEX outbox_queue ON outbox (queue, id);
