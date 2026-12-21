-- The dashboard lists a client's recent jobs (GET /v1/jobs) and counts them
-- by state for the last 24 hours (GET /v1/stats). This index serves both:
-- it finds one client's jobs, newest first, without scanning the table.
CREATE INDEX jobs_by_client_recent ON jobs (api_key_id, created_at DESC);
