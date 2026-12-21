package job

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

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

// Create inserts a new job (queued or scheduled) and returns it, with
// created = true.
//
// If nj has an IdempotencyKey that this client already used, no new job is
// inserted: Create returns the ORIGINAL job with created = false. This is
// safe even when two identical requests arrive at the same instant, because
// the database decides, not our code:
//
//   - The unique index on (api_key_id, idempotency_key) lets only one
//     INSERT succeed. The other request's INSERT waits for the first to
//     commit, then "ON CONFLICT DO NOTHING" makes it insert nothing.
//   - That request then reads the winner's row with a plain SELECT.
//
// A "check first, then insert" approach in Go would have a race: both
// requests could check, both see nothing, and both insert.
func (r *Repository) Create(ctx context.Context, nj NewJob) (j Job, created bool, err error) {
	// An empty key is stored as NULL. The unique index is partial (WHERE
	// idempotency_key IS NOT NULL), so jobs without a key never conflict.
	var key *string
	if nj.IdempotencyKey != "" {
		key = &nj.IdempotencyKey
	}

	row := r.pool.QueryRow(ctx, `
		INSERT INTO jobs (api_key_id, type, provider, payload, priority, state,
		                  max_attempts, run_at, idempotency_key, queued_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9,
		        CASE WHEN $6 = 'queued' THEN now() END)
		ON CONFLICT (api_key_id, idempotency_key) WHERE idempotency_key IS NOT NULL
		DO NOTHING
		RETURNING `+columns,
		nj.APIKeyID, nj.Type, nj.Provider, nj.Payload, nj.Priority, nj.State,
		nj.MaxAttempts, nj.RunAt, key)

	j, err = scanJob(row)
	if err == nil {
		return j, true, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) || key == nil {
		return Job{}, false, fmt.Errorf("insert job: %w", err)
	}

	// No row returned: the key was already used. Return that job.
	j, err = scanJob(r.pool.QueryRow(ctx, `
		SELECT `+columns+` FROM jobs
		WHERE api_key_id = $1 AND idempotency_key = $2`, nj.APIKeyID, *key))
	if err != nil {
		return Job{}, false, fmt.Errorf("load job for idempotency key: %w", err)
	}
	return j, false, nil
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
func (r *Repository) MarkSucceeded(ctx context.Context, id string, attempt int, result json.RawMessage, tokensIn, tokensOut int, costUSD float64) error {
	tag, err := r.pool.Exec(ctx, `
		UPDATE jobs
		SET state = 'succeeded', result = $3, tokens_in = $4, tokens_out = $5,
		    cost_usd = $6, last_error = NULL, finished_at = now()
		WHERE id = $1 AND state = 'running' AND attempt = $2`,
		id, attempt, result, tokensIn, tokensOut, costUSD)
	if err != nil {
		return fmt.Errorf("mark job %s succeeded: %w", id, err)
	}
	if tag.RowsAffected() == 0 {
		return ErrStaleAttempt
	}
	return nil
}

// MarkDead records a permanent failure for the given attempt: either the
// error was not retryable, or the job has used up all its attempts.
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

// MarkRetrying records a retryable failure and when the next attempt is due.
// The job waits in the "retrying" state until the scheduler re-queues it.
func (r *Repository) MarkRetrying(ctx context.Context, id string, attempt int, reason string, runAt time.Time) error {
	tag, err := r.pool.Exec(ctx, `
		UPDATE jobs
		SET state = 'retrying', last_error = $3, run_at = $4
		WHERE id = $1 AND state = 'running' AND attempt = $2`,
		id, attempt, reason, runAt)
	if err != nil {
		return fmt.Errorf("mark job %s retrying: %w", id, err)
	}
	if tag.RowsAffected() == 0 {
		return ErrStaleAttempt
	}
	return nil
}

// MarkQueued moves a scheduled or retrying job back to queued. The scheduler
// calls it when the job's run_at time arrives. Returns ErrNotClaimable if
// the job is in any other state (e.g. it was cancelled meanwhile).
func (r *Repository) MarkQueued(ctx context.Context, id string) (Job, error) {
	return r.transition(ctx, `
		UPDATE jobs SET state = 'queued', queued_at = now()
		WHERE id = $1 AND state IN ('scheduled', 'retrying')
		RETURNING `+columns, id)
}

// Requeue puts a running job back in the queue because its worker stopped
// responding (crashed, killed, or frozen). It only applies while the job
// is still on the same attempt, so a worker that finished in the meantime
// wins and its result is kept.
func (r *Repository) Requeue(ctx context.Context, id string, attempt int) (Job, error) {
	return r.transition(ctx, `
		UPDATE jobs SET state = 'queued', queued_at = now()
		WHERE id = $1 AND state = 'running' AND attempt = $2
		RETURNING `+columns, id, attempt)
}

// SweepStale finds up to `limit` jobs that look lost between Postgres and
// Redis, marks them queued (resetting queued_at), and returns them so the
// caller can put them on a stream again. A job looks lost if it is:
//
//   - queued for longer than `olderThan`, or
//   - scheduled with a run_at more than `olderThan` in the past.
//
// FOR UPDATE SKIP LOCKED makes this safe with several schedulers: each one
// locks the rows it picks, and the others skip those rows instead of waiting.
func (r *Repository) SweepStale(ctx context.Context, olderThan time.Duration, limit int) ([]Job, error) {
	rows, err := r.pool.Query(ctx, `
		UPDATE jobs SET state = 'queued', queued_at = now()
		WHERE id IN (
			SELECT id FROM jobs
			WHERE (state = 'queued'    AND queued_at < now() - $1 * interval '1 millisecond')
			   OR (state = 'scheduled' AND run_at    < now() - $1 * interval '1 millisecond')
			LIMIT $2
			FOR UPDATE SKIP LOCKED
		)
		RETURNING `+columns, olderThan.Milliseconds(), limit)
	if err != nil {
		return nil, fmt.Errorf("sweep stale jobs: %w", err)
	}
	jobs, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (Job, error) {
		return scanJob(row)
	})
	if err != nil {
		return nil, fmt.Errorf("sweep stale jobs: %w", err)
	}
	return jobs, nil
}

// RequeueDead sends a dead job back to the queue (POST /v1/dlq/{id}/retry).
//
// The attempt counter keeps counting up instead of resetting to 0, so no
// attempt number is ever reused and the conditional updates stay safe. To
// give the job a fresh set of tries, max_attempts is raised by the same
// amount instead: a job that died at 5/5 continues as 5/10.
func (r *Repository) RequeueDead(ctx context.Context, id string) (Job, error) {
	return r.transition(ctx, `
		UPDATE jobs
		SET state = 'queued', max_attempts = attempt + max_attempts, finished_at = NULL,
		    queued_at = now()
		WHERE id = $1 AND state = 'dead'
		RETURNING `+columns, id)
}

// Cancel marks a job as cancelled if it has not started running.
//
// The allowed starting states come from the state machine (state.go), and
// `state = ANY($2)` checks membership in that list.
func (r *Repository) Cancel(ctx context.Context, id string) (Job, error) {
	return r.transition(ctx, `
		UPDATE jobs SET state = 'cancelled', finished_at = now()
		WHERE id = $1 AND state = ANY($2)
		RETURNING `+columns, id, sourcesOf(StateCancelled))
}

// ListDead returns a client's dead jobs, newest first.
func (r *Repository) ListDead(ctx context.Context, apiKeyID string, limit int) ([]Job, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT `+columns+` FROM jobs
		WHERE api_key_id = $1 AND state = 'dead'
		ORDER BY finished_at DESC
		LIMIT $2`, apiKeyID, limit)
	if err != nil {
		return nil, fmt.Errorf("list dead jobs: %w", err)
	}
	// pgx.CollectRows reads every row with scanJob and closes rows for us.
	jobs, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (Job, error) {
		return scanJob(row)
	})
	if err != nil {
		return nil, fmt.Errorf("list dead jobs: %w", err)
	}
	return jobs, nil
}

// List returns a client's most recent jobs, newest first. If state is not
// empty, only jobs in that state are returned.
func (r *Repository) List(ctx context.Context, apiKeyID string, state State, limit int) ([]Job, error) {
	// ($2 = '' OR state = $2) applies the filter only when one was given,
	// so a single query (and a single prepared plan) serves both cases.
	rows, err := r.pool.Query(ctx, `
		SELECT `+columns+` FROM jobs
		WHERE api_key_id = $1 AND ($2 = '' OR state = $2)
		ORDER BY created_at DESC
		LIMIT $3`, apiKeyID, string(state), limit)
	if err != nil {
		return nil, fmt.Errorf("list jobs: %w", err)
	}
	jobs, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (Job, error) {
		return scanJob(row)
	})
	if err != nil {
		return nil, fmt.Errorf("list jobs: %w", err)
	}
	return jobs, nil
}

// CountByState counts a client's jobs created since `since`, per state.
func (r *Repository) CountByState(ctx context.Context, apiKeyID string, since time.Time) (map[State]int, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT state, count(*) FROM jobs
		WHERE api_key_id = $1 AND created_at >= $2
		GROUP BY state`, apiKeyID, since)
	if err != nil {
		return nil, fmt.Errorf("count jobs: %w", err)
	}
	defer rows.Close()

	counts := map[State]int{}
	for rows.Next() {
		var s State
		var n int
		if err := rows.Scan(&s, &n); err != nil {
			return nil, fmt.Errorf("count jobs: %w", err)
		}
		counts[s] = n
	}
	return counts, rows.Err()
}

// transition runs a conditional UPDATE ... RETURNING and maps "no row
// matched" to ErrNotClaimable.
func (r *Repository) transition(ctx context.Context, sql string, args ...any) (Job, error) {
	// args ...any is a variadic parameter: any number of arguments of any
	// type, received as a slice. args... passes the slice on unchanged.
	if id, _ := args[0].(string); !validUUID(id) {
		return Job{}, ErrNotFound
	}
	j, err := scanJob(r.pool.QueryRow(ctx, sql, args...))
	if errors.Is(err, pgx.ErrNoRows) {
		return Job{}, ErrNotClaimable
	}
	if err != nil {
		return Job{}, fmt.Errorf("update job %v: %w", args[0], err)
	}
	return j, nil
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
