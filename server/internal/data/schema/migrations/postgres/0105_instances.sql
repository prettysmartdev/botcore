-- The instances of botcore that are running on this database, so that each can
-- find the others for the bus between them. No address has to be configured. An
-- instance writes its row again every few seconds and deletes it when it stops.
-- The row of one that died counts for nothing after a while, by seen_at.
--
-- Nothing else is decided by this table: who runs a thread and what a reader gets
-- depend on the threads and the log alone. So the migration takes no lock that
-- anybody waits for, and a table that is there already is as good.
CREATE TABLE IF NOT EXISTS instances (
    -- The name that the instance gave itself when it started.
    id      text PRIMARY KEY,
    -- Where the other instances reach its bus, as host:port. Empty if it has none.
    address text NOT NULL,
    -- The last sign of life, by the database's clock.
    seen_at timestamptz NOT NULL
) WITH (fillfactor = 50); -- each row is written again and again
