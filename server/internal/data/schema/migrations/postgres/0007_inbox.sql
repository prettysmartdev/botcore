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
    -- The limits of the submit. 0 means none.
    max_queued integer NOT NULL,
    max_tenant integer NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    -- Null while the row waits. Only rows that became no turn of their own stay
    -- after that, so that their id can still be read: with turn_id set, the key
    -- had been used by that turn, and with refused set, the thread was gone.
    decided_at timestamptz,
    turn_id    uuid,
    refused    text NOT NULL DEFAULT '',
    error      text NOT NULL DEFAULT ''
);
CREATE INDEX inbox_waiting ON inbox (thread_id, seq) WHERE decided_at IS NULL;
CREATE INDEX inbox_tenant ON inbox (tenant) WHERE decided_at IS NULL;
-- A key waits once per thread. Whoever inserts it again waits for the first
-- transaction to end.
CREATE UNIQUE INDEX inbox_key ON inbox (thread_id, key) WHERE decided_at IS NULL;
CREATE INDEX inbox_decided ON inbox (thread_id) WHERE decided_at IS NOT NULL;
CREATE INDEX inbox_refused ON inbox (decided_at) WHERE refused <> '';

ALTER TABLE turns
    -- Why the turn was refused after its submit was committed: the code of an
    -- error. Such a turn has failed and never ran.
    ADD COLUMN refused     text NOT NULL DEFAULT '',
    -- The turn has ended and the log doesn't say so yet. Only the owner of the
    -- thread can write that.
    ADD COLUMN unannounced boolean NOT NULL DEFAULT false;
CREATE INDEX turns_unannounced ON turns (thread_id, n) WHERE unannounced;

-- For steer that came through the inbox: the id that its submit returned. If
-- nobody takes the input, the turn it becomes has that id.
ALTER TABLE signals ADD COLUMN submit_id uuid;
CREATE UNIQUE INDEX signals_submit_id ON signals (submit_id) WHERE submit_id IS NOT NULL;

-- Submits for one tenant don't wait for each other any more, except near the
-- tenant's limit, and then with advisory locks.
DROP TABLE tenant_submits;
