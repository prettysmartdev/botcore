-- The key of the installation leaves the database. The person who installs botcore
-- makes it, and every instance gets it from outside. What stays here is a check value
-- that is derived from it, so that instances with different keys can't work on one
-- database. The key can't be worked out from that value.
--
-- So nothing in the database can make an identifier any more. The trigger still stores
-- the names of a new thread in the transaction that creates it, and leaves the
-- identifier empty. botcore fills it in before somebody looks for one.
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
    INSERT INTO known_names (kind, name)
        SELECT kind, name
        FROM (VALUES (1, 'tenant', NEW.tenant), (2, 'runtime', NEW.runtime)) new (n, kind, name)
        ORDER BY n
        ON CONFLICT DO NOTHING;
    INSERT INTO known_runtimes (tenant_key, runtime) VALUES (tenant_is, NEW.runtime) ON CONFLICT DO NOTHING;
    RETURN NULL;
END $$;
REVOKE EXECUTE ON FUNCTION botcore_know_thread() FROM PUBLIC;
DROP FUNCTION IF EXISTS botcore_name_id(bytea, text, text);

-- The old key goes, and nothing carries it over: there was no release with it. The
-- identifiers were made with it, so they go too, and are made anew with the new key.
-- Page tokens that were given out stop working.
DROP TABLE IF EXISTS installation;
CREATE TABLE installation (
    one       boolean PRIMARY KEY DEFAULT true CHECK (one),
    -- Derived from the installation's key for this alone. The first instance that starts
    -- stores it, and every instance compares its own with it before it works.
    key_check bytea NOT NULL CHECK (octet_length(key_check) = 32)
);
UPDATE known_names SET id = NULL WHERE id IS NOT NULL;
-- Whoever fills them in takes them in the order of their names, 1000 at a time. In
-- known_names_id they have no order, so each time all that are left would be sorted.
CREATE INDEX IF NOT EXISTS known_names_unnamed ON known_names (kind, name) WHERE id IS NULL;
