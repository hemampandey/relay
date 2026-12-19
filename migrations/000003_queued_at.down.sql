DROP INDEX IF EXISTS jobs_scheduled_due;
DROP INDEX IF EXISTS jobs_queued_since;
ALTER TABLE jobs DROP COLUMN IF EXISTS queued_at;
