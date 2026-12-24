-- Set on a parked turn when something that it may wait for has happened: an
-- answer, or the end of a child. Without it, a thread that is ready for another
-- reason leaves its parked turn alone.
ALTER TABLE turns ADD COLUMN resume boolean NOT NULL DEFAULT false;
-- What the reasons were so far isn't known, so each of these looks once.
UPDATE turns SET resume = true WHERE status = 'parked'
    AND thread_id IN (SELECT id FROM threads WHERE ready_at IS NOT NULL);
