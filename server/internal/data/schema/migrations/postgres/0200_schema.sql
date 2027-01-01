-- All of botcore's tables. They go into whatever schema the connection's search_path
-- selects: first the threads with what belongs to each, then what comes in and goes out
-- beside them, then the names of tenants and runtimes, and last what the instances share.
--
-- Turn ids in events, signals, outbox, inbox and threads.parent_turn_id are not
-- foreign keys: a turn is only ever deleted with its thread, and the cascade from
-- threads covers that without an index per table.
--
-- Functions replace those that are there: whoever drops the tables to begin anew leaves
-- them behind.

-- Shared definitions a thread can start from.
CREATE TABLE bots (
    name       text NOT NULL,
    version    integer NOT NULL,
    runtime    text NOT NULL,
    refs       jsonb NOT NULL DEFAULT '{}',
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT bots_pkey PRIMARY KEY (name, version) -- botcore knows the error by this name
);

CREATE TABLE threads (
    id             uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    -- The first tier of the scope.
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
    -- The owner holds the thread and runs no turn. ready_at is null until
    -- there is something for the owner to ask for.
    idle           boolean NOT NULL DEFAULT false,
    -- The thread was cancelled together with the turn or tree it belongs
    -- to, so its result is not sent to its parent as a new turn.
    orphaned       boolean NOT NULL DEFAULT false,
    -- The position of the thread's last event.
    log_pos        bigint NOT NULL DEFAULT 0,

    created_at     timestamptz NOT NULL DEFAULT clock_timestamp(),
    FOREIGN KEY (bot_name, bot_version) REFERENCES bots (name, version),
    CONSTRAINT threads_spawn_key UNIQUE (parent_turn_id, spawn_key)
)
-- The statistics of this table and of turns have to follow the work, and not the size of
-- the table. Postgres plans with how many entries the indexes of unfinished turns and of
-- threads that are ready had when it last counted. By default it counts again after a
-- tenth of the table has changed. If the last time was a quiet moment, it believes until
-- then that there are none, and reads all of them where one would do.
WITH (autovacuum_analyze_scale_factor = 0, autovacuum_analyze_threshold = 2000,
    autovacuum_vacuum_scale_factor = 0.02, autovacuum_vacuum_threshold = 2000);
-- The look for ready threads takes a few tenants, and of each the threads that
-- have been ready longest. So it goes from tenant to tenant in the order of
-- their hashes, and reads no more than it returns.
CREATE INDEX threads_runnable ON threads (runtime, hashtextextended(tenant, 0), tenant, ready_at)
    WHERE ready_at IS NOT NULL AND owner IS NULL AND NOT settle;
-- Threads that need the engine itself, once their lease has run out.
CREATE INDEX threads_engine ON threads (ready_at) WHERE ready_at IS NOT NULL AND (settle OR owner IS NOT NULL);
CREATE INDEX threads_owner ON threads (owner) WHERE owner IS NOT NULL;
CREATE INDEX threads_parent ON threads (parent_id) WHERE parent_id IS NOT NULL;
CREATE INDEX threads_root ON threads (root_id);
-- A list of a scope goes through its threads in this order, and live reads of a narrow
-- scope find their threads here.
CREATE INDEX threads_scope ON threads (scope text_pattern_ops, id);
-- A list of the threads of a runtime.
CREATE INDEX threads_runtime ON threads (runtime, id);

CREATE TABLE turns (
    id               uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    thread_id        uuid NOT NULL REFERENCES threads (id) ON DELETE CASCADE,
    -- These three are the thread's and never change. They are here so that
    -- unfinished turns can be counted from an index alone.
    tenant           text NOT NULL,
    root_id          uuid NOT NULL,
    parent_id        uuid, -- null for a root
    n                bigint NOT NULL,
    key              text, -- against double submits
    input            jsonb NOT NULL,
    -- What the spans of the turn go under: a traceparent of the W3C, and after a space
    -- the tracestate if there is one. Null if there is none. The input brings it, and it
    -- goes along to wherever the input goes.
    trace_context    text,
    status           text NOT NULL DEFAULT 'queued'
                     CHECK (status IN ('queued', 'running', 'parked', 'done', 'failed', 'cancelled')),
    attempts         integer NOT NULL DEFAULT 0,
    -- How often a runner that had to stop has handed this turn back since it last parked,
    -- without that start counting as an attempt. There is a limit to it, or a turn that
    -- makes its runner stop would go around without end.
    handbacks        integer NOT NULL DEFAULT 0,
    -- The turn had run in one of those starts, so it isn't taken for one that never began.
    ran              boolean NOT NULL DEFAULT false,
    runtime_version  text NOT NULL DEFAULT '',
    can_park         boolean NOT NULL DEFAULT false,
    can_steer        boolean NOT NULL DEFAULT false,
    -- The thread's epoch when the turn last started.
    epoch            bigint NOT NULL DEFAULT 0,
    cancel_requested boolean NOT NULL DEFAULT false,
    -- Set on a parked turn when something that it may wait for has happened: an
    -- answer, or the end of a child. Without it, a thread that is ready for
    -- another reason leaves its parked turn alone.
    resume           boolean NOT NULL DEFAULT false,
    result           jsonb,
    error            text NOT NULL DEFAULT '',
    created_at       timestamptz NOT NULL DEFAULT clock_timestamp(),
    started_at       timestamptz,
    ended_at         timestamptz,
    UNIQUE (thread_id, n),
    UNIQUE (thread_id, key)
) WITH (autovacuum_analyze_scale_factor = 0, autovacuum_analyze_threshold = 2000, -- as of threads
    autovacuum_vacuum_scale_factor = 0.02, autovacuum_vacuum_threshold = 2000);
CREATE INDEX turns_open ON turns (thread_id, n) WHERE status IN ('queued', 'running', 'parked');
-- One turn at a time, whatever the code above does.
CREATE UNIQUE INDEX turns_one_active ON turns (thread_id) WHERE status IN ('running', 'parked');
CREATE INDEX turns_tenant ON turns (tenant) WHERE status IN ('queued', 'running', 'parked');
-- The threads of a tree that have unfinished work.
CREATE INDEX turns_live ON turns (root_id, parent_id, thread_id)
    WHERE status IN ('queued', 'running', 'parked') AND parent_id IS NOT NULL;
-- A list of the threads that are queued, running or parked.
CREATE INDEX turns_status ON turns (status, tenant, thread_id) WHERE status IN ('queued', 'running', 'parked');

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
    -- How many bytes of text the step has stored in this attempt.
    text_end   bigint NOT NULL DEFAULT 0,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (turn_id, key)
);

-- What others want the thread's owner to know.
CREATE TABLE signals (
    id            bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    thread_id     uuid NOT NULL REFERENCES threads (id) ON DELETE CASCADE,
    turn_id       uuid NOT NULL,
    kind          text NOT NULL CHECK (kind IN ('cancel', 'answer', 'child_done', 'steer')),
    key           text NOT NULL DEFAULT '',
    payload       jsonb,
    -- For steer: as in turns. Input that no step took becomes a turn.
    trace_context text,
    -- For steer: the whole thread was cancelled before anybody took it.
    cancelled     boolean NOT NULL DEFAULT false,
    -- For steer that came through the inbox: the id that its submit returned. If
    -- nobody takes the input, the turn it becomes has that id.
    submit_id     uuid,
    created_at    timestamptz NOT NULL DEFAULT clock_timestamp(),
    used_at       timestamptz
);
CREATE INDEX signals_thread ON signals (thread_id);
CREATE INDEX signals_turn ON signals (turn_id, kind);
-- Only the first answer to a question is stored.
CREATE UNIQUE INDEX signals_one_answer ON signals (turn_id, key) WHERE kind = 'answer';
-- A submit key is used once per thread, by a turn or by a steer signal.
CREATE UNIQUE INDEX signals_steer_key ON signals (thread_id, key) WHERE kind = 'steer' AND key <> '';
-- Steer input that nobody took, which counts as queued.
CREATE INDEX signals_steer_unused ON signals (thread_id) WHERE kind = 'steer' AND used_at IS NULL;
CREATE UNIQUE INDEX signals_submit_id ON signals (submit_id) WHERE submit_id IS NOT NULL;

-- The log.
CREATE TABLE events (
    thread_id  uuid NOT NULL REFERENCES threads (id) ON DELETE CASCADE,
    seq        bigint NOT NULL,
    -- The thread's, so that a feed of one tenant can be read in feed order.
    tenant     text NOT NULL,
    turn_id    uuid,
    step_key   text NOT NULL DEFAULT '',
    type       text NOT NULL,
    id         text NOT NULL DEFAULT '',
    data       jsonb,
    -- The position of an event is the id of the transaction that stored it, or
    -- the position of the event before it in the thread's log if that is higher:
    -- a transaction can get its id first and the thread's lock second. So
    -- positions never fall within a thread.
    pos        bigint NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (thread_id, seq)
);
CREATE INDEX events_feed ON events (pos, thread_id, seq);
CREATE INDEX events_tenant_feed ON events (tenant, pos, thread_id, seq);
-- A thread's events from a place in the feed on. Without it, a reader of some
-- threads goes through each of their logs from the start for every page, or
-- through the events of everybody.
CREATE INDEX events_thread_feed ON events (thread_id, pos, seq);

-- A reader trusts that whoever stores events took the feed's lock before it got
-- its transaction id, and says so in this setting. Anyone else is refused, with
-- the code for a database that is away for a moment: a mistake in this version,
-- or an instance of an older one that is still running after a migration.
CREATE OR REPLACE FUNCTION botcore_refuse_events() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'events are only stored under the feed''s lock' USING ERRCODE = 'cannot_connect_now',
        HINT = 'This botcore is older than the database. Replace it with the version that migrated it.';
END $$;
CREATE TRIGGER events_need_the_lock BEFORE INSERT ON events FOR EACH STATEMENT
    WHEN (current_setting('botcore.feed', true) IS DISTINCT FROM 'locked')
    EXECUTE FUNCTION botcore_refuse_events();

-- Opaque values a runtime saved, and where the log was then.
CREATE TABLE refs (
    thread_id uuid NOT NULL REFERENCES threads (id) ON DELETE CASCADE,
    key       text NOT NULL,
    value     text NOT NULL,
    seq       bigint NOT NULL,
    PRIMARY KEY (thread_id, key)
);

-- Jobs to send after the commit. There is no foreign key to threads: a job that
-- was committed is sent, even if its thread is deleted first.
CREATE TABLE outbox (
    id         bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    -- The job's id, the same on every delivery.
    job_id     uuid NOT NULL DEFAULT gen_random_uuid() UNIQUE,
    thread_id  uuid NOT NULL,
    turn_id    uuid,
    queue      text NOT NULL,
    kind       text NOT NULL,
    data       jsonb,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    -- How many times an instance took the job to send it.
    attempts   integer NOT NULL DEFAULT 0,
    -- Nobody else takes the job before this time. Null until it was taken.
    sent_until timestamptz
);
CREATE INDEX outbox_queue ON outbox (queue, id);

-- Deleted threads whose runtime has not confirmed that it cleaned up. The
-- thread is gone, so there is no foreign key.
CREATE TABLE deletions (
    id         bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    thread_id  uuid NOT NULL,
    runtime    text NOT NULL,
    -- The first tier of the scope. A runner hears only of its tenants' deletions.
    tenant     text NOT NULL,
    scope      text NOT NULL,
    -- The bot's refs overlaid with the thread's: {"key":{"value":v,"seq":n}}
    refs       jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    -- Not to be sent before this: until then the runner that had the thread
    -- may still use what the refs name, or the runner it was sent to has
    -- time to confirm. Null if there is nothing to wait for.
    sent_until timestamptz,
    -- Names the last time that the deletion was handed out. Only a confirmation
    -- that has it counts.
    take       text,
    -- How often it was handed out. Each time it is left alone for longer.
    takes      integer NOT NULL DEFAULT 0
);
CREATE INDEX deletions_runtime ON deletions (runtime, id);

-- What was submitted and is not a turn yet. botcore turns each row into a turn
-- once it is committed, and deletes it. An app that submits in a transaction of
-- its own only inserts here. There is no foreign key to threads: its check would
-- lock the thread's row until the app commits.
CREATE TABLE inbox (
    -- The order in which rows were inserted, which is not that of the commits.
    seq              bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    -- The id that the turn will have.
    id               uuid NOT NULL DEFAULT gen_random_uuid() UNIQUE,
    thread_id        uuid NOT NULL,
    -- The thread's, which never change.
    tenant           text NOT NULL,
    scope            text NOT NULL,
    -- One that is too long for the indexes on turns and signals would never become
    -- a turn, and everything behind it on the thread would wait forever.
    key              text CONSTRAINT inbox_key_fits CHECK (octet_length(key) <= 2600),
    input            jsonb NOT NULL,
    trace_context    text, -- as in turns
    mode             text NOT NULL CHECK (mode IN ('queue', 'steer')),
    -- A row that an app committed is final: no limit refuses it any more. One of
    -- the API can still be refused, because its caller waits for the decision.
    origin           text NOT NULL CHECK (origin IN ('api', 'app')),
    -- It was cancelled while it waited.
    cancel_requested boolean NOT NULL DEFAULT false,
    created_at       timestamptz NOT NULL DEFAULT clock_timestamp(),
    -- Null while the row waits. Only rows that became no turn of their own stay
    -- after that, so that their id can still be read: with turn_id set, the key
    -- had been used by that turn, and refused says why there is none.
    decided_at       timestamptz,
    turn_id          uuid,
    refused          text CHECK (refused IN ('busy', 'not_found')),
    error            text NOT NULL DEFAULT ''
) WITH (autovacuum_vacuum_scale_factor = 0.01, autovacuum_vacuum_threshold = 1000); -- most rows live for a moment
-- A key is looked up here too, among the few rows of its thread. No index makes
-- it unique: a submit would wait for another app's transaction that has the same
-- key. The first row to be moved gets the turn.
CREATE INDEX inbox_waiting ON inbox (thread_id, seq) WHERE decided_at IS NULL;
CREATE INDEX inbox_tenant ON inbox (tenant) WHERE decided_at IS NULL;
CREATE INDEX inbox_decided ON inbox (thread_id) WHERE decided_at IS NOT NULL;
CREATE INDEX inbox_old ON inbox (decided_at) WHERE decided_at IS NOT NULL;

-- The names behind the identifiers of tenants and runtimes in the metrics. Each name that
-- a thread ever had is here, also after the thread was deleted.
CREATE TABLE known_names (
    kind text NOT NULL CHECK (kind IN ('tenant', 'runtime')),
    -- Byte by byte, so that a list has the same order on every database.
    name text COLLATE "C" NOT NULL,
    -- The identifier. It is random and made here when the name is stored for the first
    -- time: 62 bits that say nothing about the name.
    id   text NOT NULL,
    PRIMARY KEY (kind, name)
);
-- No two names get the same identifier. Whoever would be the second, which is less likely
-- than one in a million for a million names, can't create that thread, and gets another
-- identifier with the next try. The index is without the name, which can be as long as
-- threads_runtime lets it be: there would be no room for the two.
CREATE UNIQUE INDEX known_names_id ON known_names (id);

-- The runtimes of each tenant: those that a thread of its ever had. A tenant may see
-- these and no other.
CREATE TABLE known_runtimes (
    -- The first 16 bytes of the SHA-256 of the tenant's name. An index has no room for two
    -- long names, but for this and any runtime that fits into threads_runtime.
    tenant_key uuid NOT NULL,
    runtime    text COLLATE "C" NOT NULL,
    PRIMARY KEY (tenant_key, runtime)
);

-- Whoever creates a thread stores its names in the same transaction. The database does
-- it and not botcore, so there is no thread without them, whoever created it. And it is
-- done again if they were lost or the table comes from an older backup, without any
-- instance having to notice.
--
-- It comes at the very end of the transaction, so a name that is new is locked only
-- while that one commits. If two transactions bring the same new name at once, the
-- second one waits for so long. All store the tenant first, then the runtime and then the
-- two together, and a transaction creates one thread, so no two of them wait for each
-- other.
--
-- It runs as the role that made it, so whoever creates threads needs no right to these
-- tables. For the same reason nobody else may make a trigger with it. The tables are
-- those beside threads, also if the schema gets another name. Postgres keeps the plans of
-- these statements for the connection, which EXECUTE would make anew for each thread.
-- That took nearly as long as all the rest of creating one.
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
CREATE CONSTRAINT TRIGGER threads_are_known AFTER INSERT ON threads
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION botcore_know_thread();

-- The runners that are connected to any instance. It is only there to be listed:
-- nothing is dispatched by it. Each instance writes down its own runners, does so
-- again every few seconds, and deletes one that leaves. The rows of an instance
-- that died count for nothing after a while, by seen_at.
CREATE TABLE runners (
    -- As in threads.owner: the token's id and the runner's own.
    owner        text PRIMARY KEY,
    -- Names one connection, so that nobody deletes or renews the row of another.
    conn         text NOT NULL,
    -- The instance that has the connection.
    instance     text NOT NULL,
    -- Empty for a runner without a stored token.
    token_id     text NOT NULL,
    -- The runner's own id.
    runner_id    text NOT NULL,
    -- [{"name":n,"version":v,"replay":b,"steer":b,"park":b}]
    runtimes     jsonb NOT NULL,
    -- Null means all.
    tenants      text[],
    max_turns    integer NOT NULL,
    protocol     text NOT NULL,
    connected_at timestamptz NOT NULL,
    seen_at      timestamptz NOT NULL
) WITH (fillfactor = 50); -- each row is written again and again

-- The instances of botcore that are running on this database, so that each can find the
-- others for the bus between them. No address has to be configured. An instance writes its
-- row again every few seconds and deletes it when it stops. The row of one that died counts
-- for nothing after a while, by seen_at.
--
-- Nothing else is decided by this table: who runs a thread and what a reader gets depend
-- on the threads and the log alone.
CREATE TABLE instances (
    -- The name that the instance gave itself when it started.
    id      text PRIMARY KEY,
    -- Where the other instances reach its bus, as host:port. Empty if it has none.
    address text NOT NULL,
    -- The last sign of life, by the database's clock.
    seen_at timestamptz NOT NULL
) WITH (fillfactor = 50); -- as runners

-- What the database knows of the key of the installation. The person who installs botcore
-- makes the key, and every instance gets it from outside. Here is only a check value, so
-- that instances with different keys can't work on one database. The key can't be worked
-- out from that. A migration makes this table again if it was lost: schema.go has it too.
CREATE TABLE installation (
    one       boolean PRIMARY KEY DEFAULT true CHECK (one),
    -- Derived from the key for this alone. The first instance that starts stores it, and
    -- every instance compares its own with it before it works.
    key_check bytea NOT NULL CHECK (octet_length(key_check) = 32)
);

-- Who may call botcore.
CREATE TABLE tokens (
    -- The part of a token that names it. It is no secret.
    id         text PRIMARY KEY,
    kind       text NOT NULL CHECK (kind IN ('service', 'runner', 'admin')),
    name       text NOT NULL,
    -- SHA-256 of the whole token, in hex. The token itself is stored nowhere.
    hash       text NOT NULL,
    -- The grant of a service token. The scope is a path, as in threads.
    scope      text NOT NULL DEFAULT '',
    verbs      text[] NOT NULL DEFAULT '{}',
    -- What a runner token names.
    runtimes   text[] NOT NULL DEFAULT '{}',
    tenants    text[] NOT NULL DEFAULT '{}',
    -- The runtimes that a turn under a runner token may start children on,
    -- besides those that the token runs.
    spawns     text[] NOT NULL DEFAULT '{}',
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    revoked_at timestamptz
);

-- What tells one history of the database from another. It changes when commits
-- can have been lost or taken back:
--   cluster: transaction ids mean something else in another one.
--   timeline: a promoted standby and a restore to a point in time start one.
--   stats_since: Postgres begins its statistics anew when it starts without
--     having been shut down, so also from the copy of a running server's disk.
--   events_table: a dump that is restored makes the table anew.
--   database: a copy with CREATE DATABASE ... TEMPLATE is another one, and all of
--     the above is the same in it. A new name changes nothing.
-- Null means that this role or server doesn't tell. It runs as the role that made
-- it, so all roles get the same.
CREATE OR REPLACE FUNCTION botcore_history(log regclass)
RETURNS TABLE (cluster text, timeline bigint, stats_since timestamptz, events_table oid, database oid)
LANGUAGE plpgsql STABLE SECURITY DEFINER ROWS 1 SET search_path = pg_catalog AS $$
BEGIN
    IF has_function_privilege('pg_control_system()', 'execute') THEN
        cluster := (SELECT system_identifier::text FROM pg_control_system());
    END IF;
    BEGIN
        timeline := ('x' || left(pg_walfile_name(pg_current_wal_lsn()), 8))::bit(32)::bigint;
    EXCEPTION WHEN OTHERS THEN
        -- Right after a promotion this can still be the old one.
        BEGIN
            timeline := (SELECT timeline_id FROM pg_control_checkpoint());
        EXCEPTION WHEN OTHERS THEN
            NULL;
        END;
    END;
    stats_since := pg_stat_get_bgwriter_stat_reset_time();
    events_table := log::oid;
    database := (SELECT oid FROM pg_database WHERE datname = current_database());
    RETURN NEXT;
END $$;

-- One row: what every reader and writer of the feed agrees on.
CREATE TABLE feed (
    one          boolean PRIMARY KEY DEFAULT true CHECK (one),
    -- Every cursor starts with this. It is raised when old cursors may no
    -- longer be trusted. It is the time in seconds above 31 random bits, so that
    -- no two histories of a database give out the same one.
    generation   bigint NOT NULL,
    -- Added to transaction ids to make positions. A dump that is restored into
    -- another cluster holds positions from the old one, and transaction ids
    -- start again. Raising the generation sets this so that they go on.
    pos_offset   bigint NOT NULL DEFAULT 0,
    -- How many deletes there were, so that whoever keeps events in memory
    -- learns of the next one.
    deletes      bigint NOT NULL DEFAULT 0,
    -- The history that the generation belongs to, as botcore_history gives it. In
    -- another one it is raised. In another cluster, feeds can't be read until an
    -- operator raises it.
    cluster      text,
    timeline     bigint,
    stats_since  timestamptz,
    events_table oid NOT NULL,
    database     oid NOT NULL,
    -- The log is known to come from another cluster.
    moved        boolean NOT NULL DEFAULT false
);
INSERT INTO feed (generation, cluster, timeline, stats_since, events_table, database)
    SELECT (extract(epoch FROM clock_timestamp())::bigint << 31) + 1 + floor(random() * 2147483647)::bigint,
        h.cluster, h.timeline, h.stats_since, h.events_table, h.database
    FROM botcore_history('events') h;
