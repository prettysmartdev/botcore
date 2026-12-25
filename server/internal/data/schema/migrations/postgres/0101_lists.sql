-- What the lists of threads and runners need.

-- First of all this waits for those who write, and has them wait until it is done.
-- An index alone would let somebody in who has locked a thread and writes it later.
-- That one would wait for the index, and the next statement here for that one. The
-- order is that in which botcore writes. Reads go on.
LOCK TABLE threads IN EXCLUSIVE MODE;
LOCK TABLE turns IN EXCLUSIVE MODE;

-- A list of a scope goes through its threads in this order. Live reads of a narrow
-- scope still find their threads here. It takes the place of threads_scope, which
-- gets another name: to drop it here would shut out everybody who reads, and could
-- wait for somebody who waits for this. MigratePostgres does that afterwards.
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

-- What this installation is. page_key seals the page tokens of lists, so that nobody
-- can read one or make one up. All instances share it, and it leaves the server
-- nowhere. The random bits of two ids are in it.
CREATE TABLE installation (
    one      boolean PRIMARY KEY DEFAULT true CHECK (one),
    page_key bytea NOT NULL CHECK (octet_length(page_key) = 32)
);
INSERT INTO installation (page_key) VALUES (sha256(uuid_send(gen_random_uuid()) || uuid_send(gen_random_uuid())));

ALTER INDEX threads_scope RENAME TO threads_scope_old;
ALTER INDEX threads_scope_id RENAME TO threads_scope;
