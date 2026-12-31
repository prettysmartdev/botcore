-- The key of the installation leaves the database, and a check value that is derived
-- from it takes its place. The comments of the Postgres migration say more. The
-- identifiers were made with the old key, so they are made anew.
DROP TABLE IF EXISTS installation;
CREATE TABLE installation (
    one       INTEGER PRIMARY KEY DEFAULT 1 CHECK (one = 1),
    key_check BLOB NOT NULL CHECK (length(key_check) = 32)
) STRICT;
UPDATE known_names SET id = NULL WHERE id IS NOT NULL;
