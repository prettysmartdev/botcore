-- The trace context of a turn, which its spans go under: a traceparent of the W3C,
-- and after a space the tracestate if there is one. Null if there is none. The input
-- brings it, and it goes along to wherever the input goes.
--
-- A column without a default changes no row, so each statement is done at once. But
-- it needs the table for itself: it waits for every transaction that has used the
-- table, and whoever comes after it waits for it, to read too. So each has a
-- transaction of its own, and has nothing else locked while it waits. Together they
-- would lock out somebody who has one of the tables and wants the next. If only some
-- of them are done, the version is still the one before, and the next migration does
-- the rest.
ALTER TABLE inbox ADD COLUMN IF NOT EXISTS trace_context text;
-- next transaction
ALTER TABLE turns ADD COLUMN IF NOT EXISTS trace_context text;
-- next transaction
-- Steer input that no step took becomes a turn.
ALTER TABLE signals ADD COLUMN IF NOT EXISTS trace_context text;
