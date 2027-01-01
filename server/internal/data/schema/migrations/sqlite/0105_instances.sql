-- The instances of botcore that are running on this database. The comments of the
-- Postgres migration say more. A file has one instance, and the table is there so
-- that both databases have the same.
CREATE TABLE IF NOT EXISTS instances (
    id      TEXT PRIMARY KEY,
    address TEXT NOT NULL,
    seen_at INTEGER NOT NULL
) STRICT;
