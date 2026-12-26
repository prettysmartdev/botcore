-- The names behind the identifiers of tenants and runtimes in the metrics. The
-- comments of the Postgres migration say more.
CREATE TABLE known_names (
    kind TEXT NOT NULL CHECK (kind IN ('tenant', 'runtime')),
    name TEXT NOT NULL,
    id   TEXT,
    PRIMARY KEY (kind, name)
) STRICT, WITHOUT ROWID;
CREATE INDEX known_names_id ON known_names (kind, id, name);
CREATE TABLE known_runtimes (
    tenant  TEXT NOT NULL,
    runtime TEXT NOT NULL,
    PRIMARY KEY (tenant, runtime)
) STRICT, WITHOUT ROWID;

-- Whoever creates a thread stores its names in the same transaction.
CREATE TRIGGER threads_are_known AFTER INSERT ON threads BEGIN
    INSERT INTO known_names (kind, name) VALUES ('tenant', new.tenant), ('runtime', new.runtime) ON CONFLICT DO NOTHING;
    INSERT INTO known_runtimes (tenant, runtime) VALUES (new.tenant, new.runtime) ON CONFLICT DO NOTHING;
END;
INSERT INTO known_runtimes (tenant, runtime) SELECT DISTINCT tenant, runtime FROM threads;
-- MigrateSQLite stores the names of the threads that are there, each time.
