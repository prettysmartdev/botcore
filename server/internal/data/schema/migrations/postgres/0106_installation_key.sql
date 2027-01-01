-- The key of the installation leaves the database. The person who installs botcore
-- makes it, and every instance gets it from outside. What stays here is a check value
-- that is derived from it, so that instances with different keys can't work on one
-- database. The key can't be worked out from that value.
--
-- The identifiers of tenants and runtimes don't come from that key. Each is random, and
-- made by the database when it stores a name for the first time: 62 bits that say nothing
-- about the name. The index sees to it that no two names get the same one. Whoever would
-- be the second, which is less likely than one in a million for a million names, can't
-- create that thread, and gets another identifier with the next try.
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
        SELECT kind, name, left(kind, 1) || '_' || replace(substr(gen_random_uuid()::text, 20), '-', '')
        FROM (VALUES (1, 'tenant', NEW.tenant), (2, 'runtime', NEW.runtime)) new (n, kind, name)
        ORDER BY n
        ON CONFLICT (kind, name) DO NOTHING;
    INSERT INTO known_runtimes (tenant_key, runtime) VALUES (tenant_is, NEW.runtime) ON CONFLICT DO NOTHING;
    RETURN NULL;
END $$;
REVOKE EXECUTE ON FUNCTION botcore_know_thread() FROM PUBLIC;
DROP FUNCTION IF EXISTS botcore_name_id(bytea, text, text);

-- The old key goes, and nothing carries it over: there was no release with it. The
-- identifiers were made with it, so each name gets a random one in place of that. Page
-- tokens that were given out stop working.
DROP TABLE IF EXISTS installation;
CREATE TABLE installation (
    one       boolean PRIMARY KEY DEFAULT true CHECK (one),
    -- Derived from the installation's key for this alone. The first instance that starts
    -- stores it, and every instance compares its own with it before it works.
    key_check bytea NOT NULL CHECK (octet_length(key_check) = 32)
);
UPDATE known_names SET id = left(kind, 1) || '_' || replace(substr(gen_random_uuid()::text, 20), '-', '');
ALTER TABLE known_names ALTER COLUMN id SET NOT NULL;
DROP INDEX known_names_id;
CREATE UNIQUE INDEX known_names_id ON known_names (id);
