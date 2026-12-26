-- The names behind the identifiers of tenants and runtimes in the metrics. Each name
-- that a thread ever had is here, also after the thread was deleted.
--
-- What the threads that are there have comes later, in transactions of its own. If one of
-- those doesn't get done, the next migration begins here again, so all of this can be
-- there already.
CREATE TABLE IF NOT EXISTS known_names (
    kind text NOT NULL CHECK (kind IN ('tenant', 'runtime')),
    -- Byte by byte, so that a list has the same order on every database.
    name text COLLATE "C" NOT NULL,
    -- The identifier, which is made from the name and installation.page_key. Null if that
    -- key was lost, until somebody looks for identifiers or migrates.
    id   text,
    PRIMARY KEY (kind, name)
);
-- Not unique: if two names ever have one identifier, both are found. Without the name,
-- which can be as long as threads_runtime lets it be: there would be no room for the two.
CREATE INDEX IF NOT EXISTS known_names_id ON known_names (kind, id);

-- The runtimes of each tenant: those that a thread of its ever had. A tenant may see
-- these and no other.
CREATE TABLE IF NOT EXISTS known_runtimes (
    -- The first 16 bytes of the SHA-256 of the tenant's name. An index has no room for two
    -- long names, but for this and any runtime that fits into threads_runtime.
    tenant_key uuid NOT NULL,
    runtime    text COLLATE "C" NOT NULL,
    PRIMARY KEY (tenant_key, runtime)
);

-- Databases from before the first release can be without it, and what follows needs it.
-- Its row comes at the end of every migration.
CREATE TABLE IF NOT EXISTS installation (
    one      boolean PRIMARY KEY DEFAULT true CHECK (one),
    page_key bytea NOT NULL CHECK (octet_length(page_key) = 32)
);

-- What model.NameIDs makes, with the key of the installation: HMAC-SHA256 of the name,
-- with a key that is made from the installation's in the same way. The identifier is the
-- first 60 bits of that, five in each character. In plpgsql, Postgres keeps the plans.
CREATE OR REPLACE FUNCTION botcore_name_id(page_key bytea, kind text, name text) RETURNS text
LANGUAGE plpgsql IMMUTABLE STRICT PARALLEL SAFE SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    digest bytea := page_key;
    message bytea;
    bits bit(256);
    first bigint;
    id text := left(kind, 1) || '_';
BEGIN
    FOREACH message IN ARRAY ARRAY[convert_to('botcore metric ids v1', 'UTF8'), convert_to(kind, 'UTF8') || '\x00' || convert_to(name, 'UTF8')] LOOP
        -- The key has half the length of a block. bit_send puts 4 bytes in front of the bits.
        bits := ('x' || encode(digest, 'hex'))::bit(256);
        digest := sha256(substr(bit_send(bits # repeat('01011100', 32)::bit(256)), 5) || decode(repeat('5c', 32), 'hex')
            || sha256(substr(bit_send(bits # repeat('00110110', 32)::bit(256)), 5) || decode(repeat('36', 32), 'hex') || message));
    END LOOP;
    first := ('x' || encode(substr(digest, 1, 8), 'hex'))::bit(64)::bigint;
    FOR i IN 0..11 LOOP
        id := id || substr('abcdefghijklmnopqrstuvwxyz234567', (first >> (59 - 5 * i) & 31)::integer + 1, 1);
    END LOOP;
    RETURN id;
END $$;

-- Whoever creates a thread stores its names in the same transaction. The database does
-- it and not botcore. So it is also done for an instance of an older version that was
-- running when this came and still is, although it knows nothing of this table, and for one
-- that starts before the version is written down. None can start after that, because
-- botcore only starts on its own version of the tables. And it
-- is done again if the table was lost or comes from an older backup, without any instance
-- having to notice.
--
-- It comes at the very end of the transaction, so a name that is new is locked only
-- while that one commits. If two transactions bring the same new name at once, the
-- second one waits for so long. All store the tenant first, then the runtime and then the
-- two together, and a transaction creates one thread, so no two of them wait for each
-- other.
--
-- It runs as the role that made it, so an older instance needs no right to a table that
-- it doesn't know. For the same reason nobody else may make a trigger with it. The
-- tables are those beside threads, also if the schema gets another name. Postgres keeps
-- the plans of these statements for the connection, which EXECUTE would make anew for
-- each thread. That took nearly as long as all the rest of creating one.
CREATE OR REPLACE FUNCTION botcore_know_thread() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    tenant_is uuid := encode(substr(sha256(convert_to(NEW.tenant, 'UTF8')), 1, 16), 'hex')::uuid;
BEGIN
    PERFORM set_config('search_path', quote_ident(TG_TABLE_SCHEMA) || ', pg_temp', true); -- until the end of the function
    IF EXISTS (SELECT FROM known_runtimes WHERE tenant_key = tenant_is AND runtime = NEW.runtime)
        AND EXISTS (SELECT FROM known_names WHERE kind = 'tenant' AND name = NEW.tenant)
        AND EXISTS (SELECT FROM known_names WHERE kind = 'runtime' AND name = NEW.runtime) THEN
        RETURN NULL;
    END IF;
    INSERT INTO known_names (kind, name, id)
        SELECT kind, name, botcore_name_id((SELECT page_key FROM installation), kind, name)
        FROM (VALUES (1, 'tenant', NEW.tenant), (2, 'runtime', NEW.runtime)) new (n, kind, name)
        ORDER BY n
        ON CONFLICT DO NOTHING;
    INSERT INTO known_runtimes (tenant_key, runtime) VALUES (tenant_is, NEW.runtime) ON CONFLICT DO NOTHING;
    RETURN NULL;
END $$;
REVOKE EXECUTE ON FUNCTION botcore_know_thread() FROM PUBLIC;
-- This waits for every transaction that has written to threads, and whoever writes there
-- after that waits for this. So a thread is either there for whoever looks for missing
-- names later, or the trigger comes for it.
DO $$ BEGIN
    IF NOT EXISTS (SELECT FROM pg_trigger WHERE tgrelid = 'threads'::regclass AND tgname = 'threads_are_known') THEN
        CREATE CONSTRAINT TRIGGER threads_are_known AFTER INSERT ON threads
            DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION botcore_know_thread();
    END IF;
END $$;

-- Now MigratePostgres stores the runtimes of each tenant, from the threads that are there.
-- That goes through all of them, so it is done once: the version is written down after it.
-- The names come at the end of every migration.

-- next transaction
