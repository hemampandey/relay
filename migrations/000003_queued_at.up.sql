-- queued_at records when a job last entered the "queued" state. The sweeper
-- uses it to find jobs that have waited suspiciously long, which happens if
-- the API saved a job but crashed (or Redis failed) before adding it to
-- Redis: the "dual write" gap.
ALTER TABLE jobs ADD COLUMN queued_at TIMESTAMPTZ;

UPDATE jobs SET queued_at = created_at WHERE state = 'queued';

-- Partial indexes for the sweeper's two questions: which queued jobs have
-- waited too long, and which scheduled jobs are long overdue.
CREATE INDEX jobs_queued_since ON jobs (queued_at) WHERE state = 'queued';
CREATE INDEX jobs_scheduled_due ON jobs (run_at) WHERE state = 'scheduled';
