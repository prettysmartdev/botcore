-- The trace context of a turn. The comments of the Postgres migration say more.
ALTER TABLE inbox ADD COLUMN trace_context TEXT;
ALTER TABLE turns ADD COLUMN trace_context TEXT;
ALTER TABLE signals ADD COLUMN trace_context TEXT;
