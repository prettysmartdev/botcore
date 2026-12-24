-- Tokens, and what the limit on a tenant's turns and the tenants of a runner
-- token need. The Postgres migration says what the columns mean. Lists are
-- JSON arrays.

CREATE TABLE tokens (
    id         TEXT NOT NULL PRIMARY KEY,
    kind       TEXT NOT NULL CHECK (kind IN ('service', 'runner', 'admin')),
    name       TEXT NOT NULL,
    hash       TEXT NOT NULL,
    scope      TEXT NOT NULL,
    verbs      TEXT NOT NULL,
    runtimes   TEXT NOT NULL,
    tenants    TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    revoked_at INTEGER
) STRICT;

-- SQLite adds a column that is not null only with a default. Every insert
-- gives a value.
ALTER TABLE turns ADD COLUMN tenant TEXT NOT NULL DEFAULT '';
UPDATE turns SET tenant = (SELECT tenant FROM threads WHERE id = turns.thread_id);
CREATE INDEX turns_tenant ON turns (tenant) WHERE status IN ('queued', 'running', 'parked');

ALTER TABLE deletions ADD COLUMN tenant TEXT NOT NULL DEFAULT '';
UPDATE deletions SET tenant = substr(scope, 1, instr(scope, '/') - 1);
