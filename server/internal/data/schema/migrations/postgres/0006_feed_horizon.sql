-- Feeds wait only for transactions that store events, and notice a restore.

-- What tells one history of the database from another. It changes when commits
-- can have been lost or taken back:
--   timeline: a promoted standby and a restore to a point in time start one.
--   statistics: Postgres begins them anew when it starts without having been shut
--     down, so also from the copy of a running server's disk. Before version 15
--     the time isn't always there, so it isn't used.
--   table: a dump that is restored makes the table anew.
--   database: a copy with CREATE DATABASE ... TEMPLATE is another one, and all of
--     the above is the same in it. A new name changes nothing.
-- "timeline ?" means that this role or server doesn't tell. Like
-- botcore_cluster(), it runs as the role that made it.
CREATE FUNCTION botcore_history(log regclass) RETURNS text
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $$
DECLARE
    timeline text;
    since    text;
BEGIN
    BEGIN
        timeline := ('x' || left(pg_walfile_name(pg_current_wal_lsn()), 8))::bit(32)::int::text;
    EXCEPTION WHEN OTHERS THEN
        -- Right after a promotion this can still be the old one.
        BEGIN
            timeline := (SELECT timeline_id::text FROM pg_control_checkpoint());
        EXCEPTION WHEN OTHERS THEN
            NULL;
        END;
    END;
    IF current_setting('server_version_num')::int >= 150000 THEN
        since := extract(epoch FROM pg_stat_get_bgwriter_stat_reset_time())::text;
    END IF;
    RETURN format('timeline %s, statistics %s, table %s, database %s', coalesce(timeline, '?'), coalesce(since, '?'), log::oid,
        (SELECT oid FROM pg_database WHERE datname = current_database()));
END $$;

-- The history that the generation belongs to. In another one it is raised.
ALTER TABLE feed ADD COLUMN history text;
UPDATE feed SET history = botcore_history('events');
ALTER TABLE feed ALTER COLUMN history SET NOT NULL;

-- A reader trusts that whoever stores events took the feed's lock before it got
-- its transaction id, and says so in this setting. Anyone else is refused: a
-- mistake in this version, or an instance of an older one that is still
-- running. That one takes the code for a database that is away for a moment.
-- Creating the trigger waits for the transactions that have stored something.
CREATE FUNCTION botcore_refuse_events() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'events are only stored under the feed''s lock' USING ERRCODE = 'cannot_connect_now',
        HINT = 'This botcore is older than the database. Replace it with the version that migrated it.';
END $$;
CREATE TRIGGER events_need_the_lock BEFORE INSERT ON events FOR EACH STATEMENT
    WHEN (current_setting('botcore.feed', true) IS DISTINCT FROM 'locked')
    EXECUTE FUNCTION botcore_refuse_events();
