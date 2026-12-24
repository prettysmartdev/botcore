-- Threads that stay with their runner between turns, steer, child results
-- that arrive as a turn, and deletion notices.

ALTER TABLE threads
    -- The owner holds the thread and runs no turn. ready_at is null until
    -- there is something for the owner to ask for.
    ADD COLUMN idle boolean NOT NULL DEFAULT false,
    -- The thread was cancelled together with the turn or tree it belongs
    -- to, so its result is not sent to its parent as a new turn.
    ADD COLUMN orphaned boolean NOT NULL DEFAULT false;

ALTER TABLE turns
    ADD COLUMN can_steer boolean NOT NULL DEFAULT false,
    -- The thread's epoch when the turn last started.
    ADD COLUMN epoch bigint NOT NULL DEFAULT 0;

ALTER TABLE signals
    DROP CONSTRAINT signals_kind_check,
    ADD CONSTRAINT signals_kind_check CHECK (kind IN ('cancel', 'answer', 'child_done', 'steer')),
    -- For steer: the whole thread was cancelled before anybody took it.
    ADD COLUMN cancelled boolean NOT NULL DEFAULT false;
-- A submit key is used once per thread, by a turn or by a steer signal.
CREATE UNIQUE INDEX signals_steer_key ON signals (thread_id, key) WHERE kind = 'steer' AND key <> '';
-- Steer input that nobody took, which counts as queued.
CREATE INDEX signals_steer_unused ON signals (thread_id) WHERE kind = 'steer' AND used_at IS NULL;

-- Deleted threads whose runtime has not confirmed that it cleaned up. The
-- thread is gone, so there is no foreign key.
CREATE TABLE deletions (
    id         bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    thread_id  uuid NOT NULL,
    runtime    text NOT NULL,
    scope      text NOT NULL,
    -- The bot's refs overlaid with the thread's: {"key":{"value":v,"seq":n}}
    refs       jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    -- Not to be sent before this: until then the runner that had the thread
    -- may still use what the refs name, or the runner it was sent to has
    -- time to confirm. Null if there is nothing to wait for.
    sent_until timestamptz
);
CREATE INDEX deletions_runtime ON deletions (runtime, id);
