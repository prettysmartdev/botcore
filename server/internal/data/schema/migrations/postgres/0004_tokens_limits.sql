-- Tokens, and what the limit on a tenant's turns and the tenants of a runner
-- token need.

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
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    revoked_at timestamptz
);

-- The thread's tenant, so that a tenant's open turns can be counted from an
-- index alone.
ALTER TABLE turns ADD COLUMN tenant text;
UPDATE turns SET tenant = threads.tenant FROM threads WHERE threads.id = turns.thread_id;
ALTER TABLE turns ALTER COLUMN tenant SET NOT NULL;
CREATE INDEX turns_tenant ON turns (tenant) WHERE status IN ('queued', 'running', 'parked');

-- The first tier of the scope. A runner hears only of its tenants' deletions.
ALTER TABLE deletions ADD COLUMN tenant text;
UPDATE deletions SET tenant = split_part(scope, '/', 1);
ALTER TABLE deletions ALTER COLUMN tenant SET NOT NULL;
