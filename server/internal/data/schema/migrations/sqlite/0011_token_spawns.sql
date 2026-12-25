-- The runtimes that a turn under a runner token may start children on, besides
-- those that the token runs. A JSON array.
ALTER TABLE tokens ADD COLUMN spawns TEXT NOT NULL DEFAULT '[]';
