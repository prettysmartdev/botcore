-- Feeds wait only for transactions that store events.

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
