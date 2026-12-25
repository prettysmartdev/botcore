-- What the lists of threads and runners need.

-- A list of a scope goes through its threads in this order. Live reads of a narrow
-- scope still find their threads here. It takes the place of threads_scope at the
-- end: until then, everybody can read threads, and from the DROP on, nobody can.
CREATE INDEX threads_scope_id ON threads (scope text_pattern_ops, id);
-- A list of the threads of a runtime.
CREATE INDEX threads_runtime ON threads (runtime, id);
-- A list of the threads that are queued, running or parked.
CREATE INDEX turns_status ON turns (status, tenant, thread_id) WHERE status IN ('queued', 'running', 'parked');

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

DROP INDEX threads_scope;
ALTER INDEX threads_scope_id RENAME TO threads_scope;
