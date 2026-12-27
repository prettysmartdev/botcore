-- How often a runner that had to stop has handed this turn back uncounted since it last
-- parked, and whether the turn had run in one of those starts. The comments of the Postgres migration say more.
ALTER TABLE turns ADD COLUMN handbacks INTEGER NOT NULL DEFAULT 0;
ALTER TABLE turns ADD COLUMN ran INTEGER NOT NULL DEFAULT 0;
