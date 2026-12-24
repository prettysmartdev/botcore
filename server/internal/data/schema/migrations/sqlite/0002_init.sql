-- botcore's tables on SQLite, as of schema version 2, the first that
-- supports it. They hold what the Postgres tables of the same version hold;
-- the comments there say what each column means.
--
-- Ids are UUIDs as text. Times are integers, in microseconds since 1970.
-- JSON is text. AUTOINCREMENT keeps the number of a deleted row from being
-- used again.

CREATE TABLE bots (
    name       TEXT NOT NULL,
    version    INTEGER NOT NULL,
    runtime    TEXT NOT NULL,
    refs       TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (name, version)
) STRICT;

CREATE TABLE threads (
    id             TEXT NOT NULL PRIMARY KEY,
    tenant         TEXT NOT NULL,
    scope          TEXT NOT NULL,
    labels         TEXT NOT NULL,
    runtime        TEXT NOT NULL,
    bot_name       TEXT,
    bot_version    INTEGER,
    parent_id      TEXT REFERENCES threads (id),
    root_id        TEXT NOT NULL,
    depth          INTEGER NOT NULL DEFAULT 0,
    parent_turn_id TEXT,
    spawn_key      TEXT,
    last_seq       INTEGER NOT NULL DEFAULT 0,
    next_turn      INTEGER NOT NULL DEFAULT 1,
    epoch          INTEGER NOT NULL DEFAULT 0,
    owner          TEXT,
    lease_until    INTEGER,
    ready_at       INTEGER,
    settle         INTEGER NOT NULL DEFAULT 0,
    idle           INTEGER NOT NULL DEFAULT 0,
    orphaned       INTEGER NOT NULL DEFAULT 0,
    created_at     INTEGER NOT NULL,
    FOREIGN KEY (bot_name, bot_version) REFERENCES bots (name, version),
    UNIQUE (parent_turn_id, spawn_key)
) STRICT;
CREATE INDEX threads_ready ON threads (tenant, ready_at) WHERE ready_at IS NOT NULL;
CREATE INDEX threads_engine ON threads (ready_at) WHERE ready_at IS NOT NULL AND (settle OR owner IS NOT NULL);
CREATE INDEX threads_owner ON threads (owner) WHERE owner IS NOT NULL;
CREATE INDEX threads_parent ON threads (parent_id) WHERE parent_id IS NOT NULL;
CREATE INDEX threads_root ON threads (root_id);
CREATE INDEX threads_scope ON threads (scope);

CREATE TABLE turns (
    id               TEXT NOT NULL PRIMARY KEY,
    thread_id        TEXT NOT NULL REFERENCES threads (id) ON DELETE CASCADE,
    n                INTEGER NOT NULL,
    key              TEXT,
    input            TEXT NOT NULL,
    status           TEXT NOT NULL DEFAULT 'queued'
                     CHECK (status IN ('queued', 'running', 'parked', 'done', 'failed', 'cancelled')),
    attempts         INTEGER NOT NULL DEFAULT 0,
    runtime_version  TEXT NOT NULL DEFAULT '',
    can_park         INTEGER NOT NULL DEFAULT 0,
    can_steer        INTEGER NOT NULL DEFAULT 0,
    epoch            INTEGER NOT NULL DEFAULT 0,
    cancel_requested INTEGER NOT NULL DEFAULT 0,
    result           TEXT,
    error            TEXT NOT NULL DEFAULT '',
    created_at       INTEGER NOT NULL,
    started_at       INTEGER,
    ended_at         INTEGER,
    UNIQUE (thread_id, n),
    UNIQUE (thread_id, key)
) STRICT;
CREATE INDEX turns_open ON turns (thread_id, n) WHERE status IN ('queued', 'running', 'parked');
CREATE UNIQUE INDEX turns_one_active ON turns (thread_id) WHERE status IN ('running', 'parked');

CREATE TABLE steps (
    turn_id    TEXT NOT NULL REFERENCES turns (id) ON DELETE CASCADE,
    key        TEXT NOT NULL,
    kind       TEXT NOT NULL,
    effect     INTEGER NOT NULL,
    state      TEXT NOT NULL,
    attempts   INTEGER NOT NULL,
    epoch      INTEGER NOT NULL,
    value      TEXT,
    error      TEXT NOT NULL DEFAULT '',
    created_at INTEGER NOT NULL,
    PRIMARY KEY (turn_id, key)
) STRICT;

CREATE TABLE signals (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    thread_id  TEXT NOT NULL REFERENCES threads (id) ON DELETE CASCADE,
    turn_id    TEXT NOT NULL,
    kind       TEXT NOT NULL CHECK (kind IN ('cancel', 'answer', 'child_done', 'steer')),
    key        TEXT NOT NULL DEFAULT '',
    payload    TEXT,
    cancelled  INTEGER NOT NULL DEFAULT 0,
    created_at INTEGER NOT NULL,
    used_at    INTEGER
) STRICT;
CREATE INDEX signals_thread ON signals (thread_id);
CREATE INDEX signals_turn ON signals (turn_id, kind);
CREATE UNIQUE INDEX signals_one_answer ON signals (turn_id, key) WHERE kind = 'answer';
CREATE UNIQUE INDEX signals_steer_key ON signals (thread_id, key) WHERE kind = 'steer' AND key <> '';
CREATE INDEX signals_steer_unused ON signals (thread_id) WHERE kind = 'steer' AND used_at IS NULL;

CREATE TABLE events (
    -- The order in which events were stored, across all threads. One writer
    -- at a time means that it is also the order of the commits.
    row_id     INTEGER PRIMARY KEY AUTOINCREMENT,
    thread_id  TEXT NOT NULL REFERENCES threads (id) ON DELETE CASCADE,
    seq        INTEGER NOT NULL,
    turn_id    TEXT,
    step_key   TEXT NOT NULL DEFAULT '',
    type       TEXT NOT NULL,
    id         TEXT NOT NULL DEFAULT '',
    data       TEXT,
    created_at INTEGER NOT NULL,
    UNIQUE (thread_id, seq)
) STRICT;

CREATE TABLE refs (
    thread_id TEXT NOT NULL REFERENCES threads (id) ON DELETE CASCADE,
    key       TEXT NOT NULL,
    value     TEXT NOT NULL,
    seq       INTEGER NOT NULL,
    PRIMARY KEY (thread_id, key)
) STRICT;

CREATE TABLE outbox (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    thread_id  TEXT NOT NULL REFERENCES threads (id) ON DELETE CASCADE,
    turn_id    TEXT,
    queue      TEXT NOT NULL,
    kind       TEXT NOT NULL,
    data       TEXT,
    created_at INTEGER NOT NULL
) STRICT;
CREATE INDEX outbox_thread ON outbox (thread_id);

CREATE TABLE deletions (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    thread_id  TEXT NOT NULL,
    runtime    TEXT NOT NULL,
    scope      TEXT NOT NULL,
    refs       TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    sent_until INTEGER
) STRICT;
CREATE INDEX deletions_runtime ON deletions (runtime, id);
