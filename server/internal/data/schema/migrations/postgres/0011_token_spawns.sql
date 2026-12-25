-- The runtimes that a turn under a runner token may start children on, besides
-- those that the token runs.
ALTER TABLE tokens ADD COLUMN spawns text[] NOT NULL DEFAULT '{}';
