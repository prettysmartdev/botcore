-- All of botcore's tables on SQLite. They hold what the Postgres tables of the same
-- version hold, in the same order. The comments there say what each column means.
--
-- Ids are UUIDs as text. Times are integers, in microseconds since 1970.
-- JSON is text, and so are lists. AUTOINCREMENT keeps the number of a deleted
-- row from being used again.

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
-- The look for ready threads goes from tenant to tenant and reads no more than
-- it returns.
CREATE INDEX threads_runnable ON threads (runtime, tenant, ready_at)
    WHERE ready_at IS NOT NULL AND owner IS NULL AND NOT settle;
CREATE INDEX threads_engine ON threads (ready_at) WHERE ready_at IS NOT NULL AND (settle OR owner IS NOT NULL);
CREATE INDEX threads_owner ON threads (owner) WHERE owner IS NOT NULL;
CREATE INDEX threads_parent ON threads (parent_id) WHERE parent_id IS NOT NULL;
CREATE INDEX threads_root ON threads (root_id);
CREATE INDEX threads_scope ON threads (scope, id);
CREATE INDEX threads_runtime ON threads (runtime, id);

CREATE TABLE turns (
    id               TEXT NOT NULL PRIMARY KEY,
    thread_id        TEXT NOT NULL REFERENCES threads (id) ON DELETE CASCADE,
    tenant           TEXT NOT NULL,
    root_id          TEXT NOT NULL,
    parent_id        TEXT,
    n                INTEGER NOT NULL,
    key              TEXT,
    input            TEXT NOT NULL,
    trace_context    TEXT,
    status           TEXT NOT NULL DEFAULT 'queued'
                     CHECK (status IN ('queued', 'running', 'parked', 'done', 'failed', 'cancelled')),
    attempts         INTEGER NOT NULL DEFAULT 0,
    handbacks        INTEGER NOT NULL DEFAULT 0,
    ran              INTEGER NOT NULL DEFAULT 0,
    runtime_version  TEXT NOT NULL DEFAULT '',
    can_park         INTEGER NOT NULL DEFAULT 0,
    can_steer        INTEGER NOT NULL DEFAULT 0,
    epoch            INTEGER NOT NULL DEFAULT 0,
    cancel_requested INTEGER NOT NULL DEFAULT 0,
    resume           INTEGER NOT NULL DEFAULT 0,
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
CREATE INDEX turns_live ON turns (root_id, parent_id, thread_id)
    WHERE status IN ('queued', 'running', 'parked') AND parent_id IS NOT NULL;
-- For the count of a tenant's turns and for the list of threads by status, which have an
-- index each on Postgres. SQLite looks for each status by itself, and would take this one
-- for both even if there were a second one.
CREATE INDEX turns_tenant ON turns (status, tenant, thread_id) WHERE status IN ('queued', 'running', 'parked');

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
    text_end   INTEGER NOT NULL DEFAULT 0,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (turn_id, key)
) STRICT;

CREATE TABLE signals (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    thread_id     TEXT NOT NULL REFERENCES threads (id) ON DELETE CASCADE,
    turn_id       TEXT NOT NULL,
    kind          TEXT NOT NULL CHECK (kind IN ('cancel', 'answer', 'child_done', 'steer')),
    key           TEXT NOT NULL DEFAULT '',
    payload       TEXT,
    trace_context TEXT,
    cancelled     INTEGER NOT NULL DEFAULT 0,
    submit_id     TEXT,
    created_at    INTEGER NOT NULL,
    used_at       INTEGER
) STRICT;
CREATE INDEX signals_thread ON signals (thread_id);
CREATE INDEX signals_turn ON signals (turn_id, kind);
CREATE UNIQUE INDEX signals_one_answer ON signals (turn_id, key) WHERE kind = 'answer';
CREATE UNIQUE INDEX signals_steer_key ON signals (thread_id, key) WHERE kind = 'steer' AND key <> '';
CREATE INDEX signals_steer_unused ON signals (thread_id) WHERE kind = 'steer' AND used_at IS NULL;
CREATE UNIQUE INDEX signals_submit_id ON signals (submit_id) WHERE submit_id IS NOT NULL;

CREATE TABLE events (
    -- The order in which events were stored, across all threads, which is their
    -- position in the feed. One writer at a time means that it is also the order
    -- of the commits.
    row_id     INTEGER PRIMARY KEY AUTOINCREMENT,
    thread_id  TEXT NOT NULL REFERENCES threads (id) ON DELETE CASCADE,
    seq        INTEGER NOT NULL,
    tenant     TEXT NOT NULL,
    turn_id    TEXT,
    step_key   TEXT NOT NULL DEFAULT '',
    type       TEXT NOT NULL,
    id         TEXT NOT NULL DEFAULT '',
    data       TEXT,
    created_at INTEGER NOT NULL,
    UNIQUE (thread_id, seq)
) STRICT;
CREATE INDEX events_tenant_feed ON events (tenant, row_id);
CREATE INDEX events_thread_feed ON events (thread_id, row_id);

CREATE TABLE refs (
    thread_id TEXT NOT NULL REFERENCES threads (id) ON DELETE CASCADE,
    key       TEXT NOT NULL,
    value     TEXT NOT NULL,
    seq       INTEGER NOT NULL,
    PRIMARY KEY (thread_id, key)
) STRICT;

CREATE TABLE outbox (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    job_id     TEXT NOT NULL UNIQUE,
    thread_id  TEXT NOT NULL,
    turn_id    TEXT,
    queue      TEXT NOT NULL,
    kind       TEXT NOT NULL,
    data       TEXT,
    created_at INTEGER NOT NULL,
    attempts   INTEGER NOT NULL DEFAULT 0,
    sent_until INTEGER
) STRICT;
CREATE INDEX outbox_queue ON outbox (queue, id);

CREATE TABLE deletions (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    thread_id  TEXT NOT NULL,
    runtime    TEXT NOT NULL,
    tenant     TEXT NOT NULL,
    scope      TEXT NOT NULL,
    refs       TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    sent_until INTEGER,
    take       TEXT,
    takes      INTEGER NOT NULL DEFAULT 0
) STRICT;
CREATE INDEX deletions_runtime ON deletions (runtime, id);

CREATE TABLE inbox (
    seq              INTEGER PRIMARY KEY AUTOINCREMENT,
    id               TEXT NOT NULL UNIQUE,
    thread_id        TEXT NOT NULL,
    tenant           TEXT NOT NULL,
    scope            TEXT NOT NULL,
    key              TEXT,
    input            TEXT NOT NULL,
    trace_context    TEXT,
    mode             TEXT NOT NULL CHECK (mode IN ('queue', 'steer')),
    origin           TEXT NOT NULL CHECK (origin IN ('api', 'app')),
    cancel_requested INTEGER NOT NULL DEFAULT 0,
    created_at       INTEGER NOT NULL,
    decided_at       INTEGER,
    turn_id          TEXT,
    refused          TEXT CHECK (refused IN ('busy', 'not_found')),
    error            TEXT NOT NULL DEFAULT ''
) STRICT;
CREATE INDEX inbox_waiting ON inbox (thread_id, seq) WHERE decided_at IS NULL;
CREATE INDEX inbox_tenant ON inbox (tenant) WHERE decided_at IS NULL;
CREATE INDEX inbox_decided ON inbox (thread_id) WHERE decided_at IS NOT NULL;
CREATE INDEX inbox_old ON inbox (decided_at) WHERE decided_at IS NOT NULL;

CREATE TABLE known_names (
    kind TEXT NOT NULL CHECK (kind IN ('tenant', 'runtime')),
    name TEXT NOT NULL,
    id   TEXT NOT NULL,
    PRIMARY KEY (kind, name)
) STRICT, WITHOUT ROWID;
CREATE UNIQUE INDEX known_names_id ON known_names (id);

CREATE TABLE known_runtimes (
    tenant  TEXT NOT NULL,
    runtime TEXT NOT NULL,
    PRIMARY KEY (tenant, runtime)
) STRICT, WITHOUT ROWID;

-- Whoever creates a thread stores its names in the same transaction.
CREATE TRIGGER threads_are_known AFTER INSERT ON threads BEGIN
    INSERT INTO known_names (kind, name, id)
        VALUES ('tenant', new.tenant, 't_' || lower(hex(randomblob(8)))), ('runtime', new.runtime, 'r_' || lower(hex(randomblob(8))))
        ON CONFLICT (kind, name) DO NOTHING;
    INSERT INTO known_runtimes (tenant, runtime) VALUES (new.tenant, new.runtime) ON CONFLICT DO NOTHING;
END;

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

-- A file has one instance. The table is there so that both databases have the same.
CREATE TABLE instances (
    id      TEXT PRIMARY KEY,
    address TEXT NOT NULL,
    seen_at INTEGER NOT NULL
) STRICT;

CREATE TABLE installation (
    one       INTEGER PRIMARY KEY DEFAULT 1 CHECK (one = 1),
    key_check BLOB NOT NULL CHECK (length(key_check) = 32)
) STRICT;

CREATE TABLE tokens (
    id         TEXT NOT NULL PRIMARY KEY,
    kind       TEXT NOT NULL CHECK (kind IN ('service', 'runner', 'admin')),
    name       TEXT NOT NULL,
    hash       TEXT NOT NULL,
    scope      TEXT NOT NULL,
    verbs      TEXT NOT NULL,
    runtimes   TEXT NOT NULL,
    tenants    TEXT NOT NULL,
    spawns     TEXT NOT NULL DEFAULT '[]',
    created_at INTEGER NOT NULL,
    revoked_at INTEGER
) STRICT;

CREATE TABLE feed (
    one        INTEGER PRIMARY KEY DEFAULT 1 CHECK (one = 1),
    generation INTEGER NOT NULL,
    deletes    INTEGER NOT NULL DEFAULT 0,
    -- Which file the generation belongs to. In a copy that took its place, it is
    -- raised. Null until it is known.
    file       TEXT
) STRICT;
INSERT INTO feed (generation) VALUES ((CAST(strftime('%s', 'now') AS INTEGER) << 31) + 1 + (random() & 2147483647));
