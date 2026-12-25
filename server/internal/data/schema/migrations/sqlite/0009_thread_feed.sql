-- The Postgres migration says what it is for.
CREATE INDEX events_thread_feed ON events (thread_id, row_id);
