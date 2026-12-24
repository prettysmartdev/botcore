-- A thread's events from a place in the feed on. Without it, a reader of some
-- threads goes through each of their logs from the start for every page, or
-- through the events of everybody.
CREATE INDEX events_thread_feed ON events (thread_id, pos, seq);
