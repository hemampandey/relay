-- The jobs table is Relay's source of truth. Redis only carries job IDs;
-- every fact about a job (state, attempts, result, cost) lives here.

CREATE TABLE jobs (
    -- gen_random_uuid() is built into Postgres 13+, so no extension or Go
    -- UUID library is needed. Random UUIDs also don't leak how many jobs exist.
    id              UUID        PRIMARY KEY DEFAULT gen_random_uuid(),

    -- Which client submitted the job. This is the key's *identifier*
    -- (e.g. "demo-client"), never the secret key itself.
    api_key_id      TEXT        NOT NULL,

    type            TEXT        NOT NULL,
    provider        TEXT        NOT NULL,
    payload         JSONB       NOT NULL,
    priority        TEXT        NOT NULL DEFAULT 'normal'
                    CHECK (priority IN ('high', 'normal')),

    -- TEXT + CHECK instead of a Postgres ENUM: adding a state later is a
    -- simple constraint change, while ENUM values are awkward to alter.
    state           TEXT        NOT NULL
                    CHECK (state IN ('scheduled', 'queued', 'running', 'retrying',
                                     'succeeded', 'dead', 'cancelled')),

    -- attempt counts how many times a worker has started this job. Workers
    -- include it in conditional UPDATEs so a stale worker cannot overwrite
    -- the result of a newer attempt.
    attempt         INTEGER     NOT NULL DEFAULT 0 CHECK (attempt >= 0),
    max_attempts    INTEGER     NOT NULL DEFAULT 5 CHECK (max_attempts > 0),

    idempotency_key TEXT,

    result          JSONB,
    last_error      TEXT,

    tokens_in       INTEGER     NOT NULL DEFAULT 0 CHECK (tokens_in >= 0),
    tokens_out      INTEGER     NOT NULL DEFAULT 0 CHECK (tokens_out >= 0),
    -- NUMERIC, not FLOAT: money must add up exactly. Six decimal places
    -- because a single small LLM call can cost a fraction of a cent.
    cost_usd        NUMERIC(12, 6) NOT NULL DEFAULT 0 CHECK (cost_usd >= 0),

    run_at          TIMESTAMPTZ,            -- set for delayed jobs
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    started_at      TIMESTAMPTZ,
    finished_at     TIMESTAMPTZ
);

-- One job per (client, idempotency key). This constraint, not application
-- code, is what makes two simultaneous duplicate submissions safe: the
-- database lets exactly one INSERT win. It is partial because most jobs
-- have no idempotency key, and those must not collide with each other.
CREATE UNIQUE INDEX jobs_idempotency_uniq
    ON jobs (api_key_id, idempotency_key)
    WHERE idempotency_key IS NOT NULL;
