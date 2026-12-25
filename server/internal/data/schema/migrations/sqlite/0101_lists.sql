-- What the lists of threads and runners need. The comments of the Postgres
-- migration say what it is for.

DROP INDEX threads_scope;
CREATE INDEX threads_scope ON threads (scope, id);
CREATE INDEX threads_runtime ON threads (runtime, id);
-- It serves the count of a tenant's turns too. SQLite looks for each status by
-- itself, and would take such an index for that even if there were a second one.
DROP INDEX turns_tenant;
CREATE INDEX turns_tenant ON turns (status, tenant, thread_id) WHERE status IN ('queued', 'running', 'parked');

CREATE TABLE runners (
    owner        TEXT NOT NULL PRIMARY KEY,
    conn         TEXT NOT NULL,
    instance     TEXT NOT NULL,
    token_id     TEXT NOT NULL,
    runner_id    TEXT NOT NULL,
    runtimes     TEXT NOT NULL,
    tenants      TEXT,
    max_turns    INTEGER NOT NULL,
    protocol     TEXT NOT NULL,
    connected_at INTEGER NOT NULL,
    seen_at      INTEGER NOT NULL
) STRICT;

CREATE TABLE installation (
    one      INTEGER PRIMARY KEY DEFAULT 1 CHECK (one = 1),
    page_key BLOB NOT NULL CHECK (length(page_key) = 32)
) STRICT;
INSERT INTO installation (page_key) VALUES (randomblob(32));
