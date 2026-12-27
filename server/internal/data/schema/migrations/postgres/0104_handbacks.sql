-- handbacks is how often a runner that had to stop has handed this turn back since it last
-- parked, without that start counting as an attempt. There is a limit to it, or a turn that
-- makes its runner stop would go around without end. ran says that the turn had run in one
-- of those starts, so that it isn't taken for one that never began.
--
-- The defaults change no row. The statement waits for every transaction that has used the
-- table, as those of version 102 do.
ALTER TABLE turns ADD COLUMN IF NOT EXISTS handbacks integer NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS ran boolean NOT NULL DEFAULT false;
