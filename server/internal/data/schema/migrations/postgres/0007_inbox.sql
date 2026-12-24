-- Submits in an app's own transaction, which lock nothing that botcore needs.

-- What apps submitted in transactions of their own. botcore turns each row into
-- a turn once it is committed, in a transaction of its own, and deletes it. So
-- the app's transaction only inserts here. There is no foreign key to threads:
-- its check would lock the thread's row until the app commits.
CREATE TABLE inbox (
    -- The order in which rows were inserted, which is not that of the commits.
    seq        bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    -- The id that the turn will have.
    id         uuid NOT NULL DEFAULT gen_random_uuid() UNIQUE,
    thread_id  uuid NOT NULL,
    -- The thread's, which never change.
    tenant     text NOT NULL,
    scope      text NOT NULL,
    key        text,
    input      jsonb NOT NULL,
    steer      boolean NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    -- Null while the row waits. Only rows that became no turn of their own stay
    -- after that, so that their id can still be read: with turn_id set, the key
    -- had been used by that turn, and with refused set, the thread was gone.
    decided_at timestamptz,
    turn_id    uuid,
    refused    boolean NOT NULL DEFAULT false,
    error      text NOT NULL DEFAULT ''
);
CREATE INDEX inbox_waiting ON inbox (thread_id, seq) WHERE decided_at IS NULL;
CREATE INDEX inbox_tenant ON inbox (tenant) WHERE decided_at IS NULL;
-- Not unique: that would make a submit wait for another app's transaction that
-- has the same key. The first row to be moved gets the turn.
CREATE INDEX inbox_key ON inbox (thread_id, key) WHERE decided_at IS NULL;
CREATE INDEX inbox_decided ON inbox (thread_id) WHERE decided_at IS NOT NULL;
CREATE INDEX inbox_refused ON inbox (decided_at) WHERE refused;

-- For steer that came through the inbox: the id that its submit returned. If
-- nobody takes the input, the turn it becomes has that id.
ALTER TABLE signals ADD COLUMN submit_id uuid;
CREATE UNIQUE INDEX signals_submit_id ON signals (submit_id) WHERE submit_id IS NOT NULL;

-- Submits for one tenant don't wait for each other any more, except near the
-- tenant's limit, and then with advisory locks.
DROP TABLE tenant_submits;
