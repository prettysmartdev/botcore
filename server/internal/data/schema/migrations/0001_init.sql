-- botcore's tables. They go into whatever schema the connection's
-- search_path selects.
--
-- Turn ids in events, signals, outbox and threads.parent_turn_id are not
-- foreign keys: a turn is only ever deleted with its thread, and the
-- cascade from threads covers that without an index per table.

-- Shared definitions a thread can start from.
CREATE TABLE bots (
    name       text NOT NULL,
    version    integer NOT NULL,
    runtime    text NOT NULL,
    refs       jsonb NOT NULL DEFAULT '{}',
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (name, version)
);

CREATE TABLE threads (
    id             uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant         text NOT NULL,
    -- The path of tiers, such as "acme/eng/u17/".
    scope          text NOT NULL,
    labels         jsonb NOT NULL DEFAULT '{}',
    runtime        text NOT NULL,
    bot_name       text,
    bot_version    integer,

    -- The tree. root_id is the thread's own id for a root.
    parent_id      uuid REFERENCES threads (id),
    root_id        uuid NOT NULL,
    depth          integer NOT NULL DEFAULT 0,
    -- The parent's turn and step that spawned this thread.
    parent_turn_id uuid,
    spawn_key      text,

    -- The number of the last event, and of the next turn. Both change only
    -- under this row's lock, so numbers follow commit order without gaps.
    last_seq       bigint NOT NULL DEFAULT 0,
    next_turn      bigint NOT NULL DEFAULT 1,

    -- Ownership. Every claim raises the epoch.
    epoch          bigint NOT NULL DEFAULT 0,
    owner          text,
    lease_until    timestamptz,
    -- When the thread has work. Null when it has none.
    ready_at       timestamptz,
    -- A cancel is waiting, which any instance can settle without a runner.
    settle         boolean NOT NULL DEFAULT false,

    created_at     timestamptz NOT NULL DEFAULT clock_timestamp(),
    FOREIGN KEY (bot_name, bot_version) REFERENCES bots (name, version),
    CONSTRAINT threads_spawn_key UNIQUE (parent_turn_id, spawn_key)
);
CREATE INDEX threads_ready ON threads (tenant, ready_at) WHERE ready_at IS NOT NULL;
-- Threads that need the engine itself, once their lease has run out.
CREATE INDEX threads_engine ON threads (ready_at) WHERE ready_at IS NOT NULL AND (settle OR owner IS NOT NULL);
CREATE INDEX threads_owner ON threads (owner) WHERE owner IS NOT NULL;
CREATE INDEX threads_parent ON threads (parent_id) WHERE parent_id IS NOT NULL;
CREATE INDEX threads_root ON threads (root_id);
CREATE INDEX threads_scope ON threads (scope text_pattern_ops);

CREATE TABLE turns (
    id               uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    thread_id        uuid NOT NULL REFERENCES threads (id) ON DELETE CASCADE,
    n                bigint NOT NULL,
    key              text, -- against double submits
    input            jsonb NOT NULL,
    status           text NOT NULL DEFAULT 'queued'
                     CHECK (status IN ('queued', 'running', 'parked', 'done', 'failed', 'cancelled')),
    attempts         integer NOT NULL DEFAULT 0,
    runtime_version  text NOT NULL DEFAULT '',
    can_park         boolean NOT NULL DEFAULT false,
    cancel_requested boolean NOT NULL DEFAULT false,
    result           jsonb,
    error            text NOT NULL DEFAULT '',
    created_at       timestamptz NOT NULL DEFAULT clock_timestamp(),
    started_at       timestamptz,
    ended_at         timestamptz,
    UNIQUE (thread_id, n),
    UNIQUE (thread_id, key)
);
CREATE INDEX turns_open ON turns (thread_id, n) WHERE status IN ('queued', 'running', 'parked');
-- One turn at a time, whatever the code above does.
CREATE UNIQUE INDEX turns_one_active ON turns (thread_id) WHERE status IN ('running', 'parked');

-- Each turn's journal.
CREATE TABLE steps (
    turn_id    uuid NOT NULL REFERENCES turns (id) ON DELETE CASCADE,
    key        text NOT NULL,
    kind       text NOT NULL,
    effect     smallint NOT NULL,
    state      text NOT NULL,
    attempts   integer NOT NULL,
    epoch      bigint NOT NULL,
    value      jsonb,
    error      text NOT NULL DEFAULT '',
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (turn_id, key)
);

-- What others want the thread's owner to know.
CREATE TABLE signals (
    id         bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    thread_id  uuid NOT NULL REFERENCES threads (id) ON DELETE CASCADE,
    turn_id    uuid NOT NULL,
    kind       text NOT NULL CHECK (kind IN ('cancel', 'answer', 'child_done')),
    key        text NOT NULL DEFAULT '',
    payload    jsonb,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    used_at    timestamptz
);
CREATE INDEX signals_thread ON signals (thread_id);
CREATE INDEX signals_turn ON signals (turn_id, kind);
-- Only the first answer to a question is stored.
CREATE UNIQUE INDEX signals_one_answer ON signals (turn_id, key) WHERE kind = 'answer';

-- The log.
CREATE TABLE events (
    thread_id  uuid NOT NULL REFERENCES threads (id) ON DELETE CASCADE,
    seq        bigint NOT NULL,
    turn_id    uuid,
    step_key   text NOT NULL DEFAULT '',
    type       text NOT NULL,
    id         text NOT NULL DEFAULT '',
    data       jsonb,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (thread_id, seq)
);

-- Opaque values a runtime saved, and where the log was then.
CREATE TABLE refs (
    thread_id uuid NOT NULL REFERENCES threads (id) ON DELETE CASCADE,
    key       text NOT NULL,
    value     text NOT NULL,
    seq       bigint NOT NULL,
    PRIMARY KEY (thread_id, key)
);

-- Jobs to send after the commit.
CREATE TABLE outbox (
    id         bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    thread_id  uuid NOT NULL REFERENCES threads (id) ON DELETE CASCADE,
    turn_id    uuid,
    queue      text NOT NULL,
    kind       text NOT NULL,
    data       jsonb,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX outbox_thread ON outbox (thread_id);
