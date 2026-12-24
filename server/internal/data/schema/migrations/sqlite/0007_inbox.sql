-- Submits in an app's own transaction. The Postgres migration says what the
-- columns mean.

CREATE TABLE inbox (
    seq        INTEGER PRIMARY KEY AUTOINCREMENT,
    id         TEXT NOT NULL UNIQUE,
    thread_id  TEXT NOT NULL,
    tenant     TEXT NOT NULL,
    scope      TEXT NOT NULL,
    key        TEXT,
    input      TEXT NOT NULL,
    steer      INTEGER NOT NULL,
    created_at INTEGER NOT NULL,
    decided_at INTEGER,
    turn_id    TEXT,
    refused    INTEGER NOT NULL DEFAULT 0,
    error      TEXT NOT NULL DEFAULT ''
) STRICT;
CREATE INDEX inbox_waiting ON inbox (thread_id, seq) WHERE decided_at IS NULL;
CREATE INDEX inbox_tenant ON inbox (tenant) WHERE decided_at IS NULL;
CREATE INDEX inbox_key ON inbox (thread_id, key) WHERE decided_at IS NULL;
CREATE INDEX inbox_decided ON inbox (thread_id) WHERE decided_at IS NOT NULL;
CREATE INDEX inbox_refused ON inbox (decided_at) WHERE refused;

ALTER TABLE signals ADD COLUMN submit_id TEXT;
CREATE UNIQUE INDEX signals_submit_id ON signals (submit_id) WHERE submit_id IS NOT NULL;
