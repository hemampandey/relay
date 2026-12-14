-- GET /v1/dlq lists a client's dead jobs, newest first. This partial index
-- only contains dead jobs, so it stays small even with millions of
-- succeeded ones, and serves that query without scanning the table.
CREATE INDEX jobs_dead_by_client
    ON jobs (api_key_id, finished_at DESC)
    WHERE state = 'dead';
