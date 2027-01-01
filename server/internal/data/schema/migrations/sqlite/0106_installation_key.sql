-- The key of the installation leaves the database, and a check value that is derived
-- from it takes its place. The identifiers of names are random now, and made here. The
-- comments of the Postgres migration say more.
DROP TABLE IF EXISTS installation;
CREATE TABLE installation (
    one       INTEGER PRIMARY KEY DEFAULT 1 CHECK (one = 1),
    key_check BLOB NOT NULL CHECK (length(key_check) = 32)
) STRICT;
DROP TRIGGER threads_are_known;
ALTER TABLE known_names RENAME TO old_names;
DROP INDEX known_names_id;
CREATE TABLE known_names (
    kind TEXT NOT NULL CHECK (kind IN ('tenant', 'runtime')),
    name TEXT NOT NULL,
    id   TEXT NOT NULL,
    PRIMARY KEY (kind, name)
) STRICT, WITHOUT ROWID;
CREATE UNIQUE INDEX known_names_id ON known_names (id);
INSERT INTO known_names (kind, name, id) SELECT kind, name, substr(kind, 1, 1) || '_' || lower(hex(randomblob(8))) FROM old_names;
DROP TABLE old_names;
CREATE TRIGGER threads_are_known AFTER INSERT ON threads BEGIN
    INSERT INTO known_names (kind, name, id)
        VALUES ('tenant', new.tenant, 't_' || lower(hex(randomblob(8)))), ('runtime', new.runtime, 'r_' || lower(hex(randomblob(8))))
        ON CONFLICT (kind, name) DO NOTHING;
    INSERT INTO known_runtimes (tenant, runtime) VALUES (new.tenant, new.runtime) ON CONFLICT DO NOTHING;
END;
