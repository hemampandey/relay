package job

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Sentinel errors: fixed values that callers compare against with errors.Is.
var (
	// ErrNotFound means no job has the given ID.
	ErrNotFound = errors.New("job not found")
	// ErrNotClaimable means the job exists but is not in the queued state,
	// e.g. another worker already took it or it already finished.
	ErrNotClaimable = errors.New("job is not queued")
	// ErrStaleAttempt means a worker tried to record a result for an attempt
	// that is no longer current. Its update was rejected.
	ErrStaleAttempt = errors.New("job attempt is stale")
)

// Repository reads and writes jobs in Postgres.
type Repository struct {
	pool *pgxpool.Pool
}

// NewRepository returns a Repository that uses the given connection pool.
func NewRepository(pool *pgxpool.Pool) *Repository {
	return &Repository{pool: pool}
}

// columns is the SELECT list shared by every query that returns a full job,
// so scanJob always receives the columns in the same order.
// id::text and cost_usd::float8 convert to types that map simply onto Go.
const columns = `id::text, api_key_id, type, provider, payload, priority, state,
	attempt, max_attempts, result, last_error, tokens_in, tokens_out,
	cost_usd::float8, run_at, created_at, started_at, finished_at`

// Create inserts a new job in the queued state and returns it.
func (r *Repository) Create(ctx context.Context, nj NewJob) (Job, error) {
	row := r.pool.QueryRow(ctx, `
		INSERT INTO jobs (api_key_id, type, provider, payload, priority, state, max_attempts)
		VALUES ($1, $2, $3, $4, $5, 'queued', $6)
		RETURNING `+columns,
		nj.APIKeyID, nj.Type, nj.Provider, nj.Payload, nj.Priority, nj.MaxAttempts)

	j, err := scanJob(row)
	if err != nil {
		return Job{}, fmt.Errorf("insert job: %w", err)
	}
	return j, nil
}

// Get returns the job with the given ID, or ErrNotFound.
func (r *Repository) Get(ctx context.Context, id string) (Job, error) {
	if !validUUID(id) {
		return Job{}, ErrNotFound
	}
	row := r.pool.QueryRow(ctx, `SELECT `+columns+` FROM jobs WHERE id = $1`, id)
	j, err := scanJob(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return Job{}, ErrNotFound
	}
	if err != nil {
		return Job{}, fmt.Errorf("get job %s: %w", id, err)
	}
	return j, nil
}

// MarkRunning moves a job from queued to running and increments its attempt.
//
// The WHERE state = 'queued' makes this a compare-and-set: if two workers
// somehow receive the same job, only one UPDATE matches a row. The other
// gets ErrNotClaimable and must skip the job.
func (r *Repository) MarkRunning(ctx context.Context, id string) (Job, error) {
	if !validUUID(id) {
		return Job{}, ErrNotFound
	}
	row := r.pool.QueryRow(ctx, `
		UPDATE jobs
		SET state = 'running', attempt = attempt + 1, started_at = now()
		WHERE id = $1 AND state = 'queued'
		RETURNING `+columns, id)

	j, err := scanJob(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return Job{}, ErrNotClaimable
	}
	if err != nil {
		return Job{}, fmt.Errorf("mark job %s running: %w", id, err)
	}
	return j, nil
}

// MarkSucceeded records a successful result for the given attempt.
//
// The update only applies while the job is still running *that* attempt.
// A slow worker whose attempt was superseded gets ErrStaleAttempt instead
// of overwriting the newer result.
func (r *Repository) MarkSucceeded(ctx context.Context, id string, attempt int, result json.RawMessage, tokensIn, tokensOut int) error {
	tag, err := r.pool.Exec(ctx, `
		UPDATE jobs
		SET state = 'succeeded', result = $3, tokens_in = $4, tokens_out = $5,
		    last_error = NULL, finished_at = now()
		WHERE id = $1 AND state = 'running' AND attempt = $2`,
		id, attempt, result, tokensIn, tokensOut)
	if err != nil {
		return fmt.Errorf("mark job %s succeeded: %w", id, err)
	}
	if tag.RowsAffected() == 0 {
		return ErrStaleAttempt
	}
	return nil
}

// MarkDead records a permanent failure for the given attempt.
// Phase 2 adds retries; until then every failure is final.
func (r *Repository) MarkDead(ctx context.Context, id string, attempt int, reason string) error {
	tag, err := r.pool.Exec(ctx, `
		UPDATE jobs
		SET state = 'dead', last_error = $3, finished_at = now()
		WHERE id = $1 AND state = 'running' AND attempt = $2`,
		id, attempt, reason)
	if err != nil {
		return fmt.Errorf("mark job %s dead: %w", id, err)
	}
	if tag.RowsAffected() == 0 {
		return ErrStaleAttempt
	}
	return nil
}

// scanJob copies one result row into a Job. pgx.Row is an interface, so this
// works for any query that selects `columns`.
func scanJob(row pgx.Row) (Job, error) {
	var j Job
	err := row.Scan(
		&j.ID, &j.APIKeyID, &j.Type, &j.Provider, &j.Payload, &j.Priority, &j.State,
		&j.Attempt, &j.MaxAttempts, &j.Result, &j.LastError, &j.TokensIn, &j.TokensOut,
		&j.CostUSD, &j.RunAt, &j.CreatedAt, &j.StartedAt, &j.FinishedAt,
	)
	return j, err
}

// validUUID reports whether s is a well-formed UUID. Checking first turns a
// garbage ID into a clean "not found" instead of a Postgres syntax error.
func validUUID(s string) bool {
	var u pgtype.UUID
	return u.Scan(s) == nil
}
