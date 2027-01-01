-- The statistics of these two tables have to follow the work, and not the size of the
-- table. Postgres plans with how many entries the indexes of unfinished turns and of
-- threads that are ready had when it last counted. By default it counts again after a
-- tenth of the table has changed. If the last time was a quiet moment, it believes until
-- then that there are none, and reads all of them where one would do.
ALTER TABLE turns SET (autovacuum_analyze_scale_factor = 0, autovacuum_analyze_threshold = 2000,
    autovacuum_vacuum_scale_factor = 0.02, autovacuum_vacuum_threshold = 2000);
ALTER TABLE threads SET (autovacuum_analyze_scale_factor = 0, autovacuum_analyze_threshold = 2000,
    autovacuum_vacuum_scale_factor = 0.02, autovacuum_vacuum_threshold = 2000);
