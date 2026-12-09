-- TODO(me): write the down migration that exactly undoes 000001_create_jobs.up.sql.
--
-- Hints:
--   * A down migration should return the database to the state it was in
--     before the up migration ran.
--   * Think about what the up file created: a table and an index. Do you need
--     to drop the index separately, or does dropping the table remove it?
--   * Use IF EXISTS so running it on a half-migrated database doesn't fail.
--
-- Test it with:  make migrate-down   then   make migrate   (should succeed again)

DROP TABLE IF EXISTS jobs;