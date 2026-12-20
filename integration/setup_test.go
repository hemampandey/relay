//go:build integration

// The line above is a build constraint: these files are only compiled when
// you pass -tags=integration, so plain `go test ./...` stays fast and does
// not need Docker.

package integration

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	tcredis "github.com/testcontainers/testcontainers-go/modules/redis"

	"github.com/hemampandey/relay/internal/api"
	"github.com/hemampandey/relay/internal/config"
	"github.com/hemampandey/relay/internal/cost"
	"github.com/hemampandey/relay/internal/job"
	"github.com/hemampandey/relay/internal/metrics"
	"github.com/hemampandey/relay/internal/mockllm"
	"github.com/hemampandey/relay/internal/provider"
	"github.com/hemampandey/relay/internal/queue"
	"github.com/hemampandey/relay/internal/retry"
	"github.com/hemampandey/relay/internal/scheduler"
	"github.com/hemampandey/relay/internal/worker"
)

const testAPIKey = "integration-secret"

// stack is one complete, isolated Relay system for a single test.
type stack struct {
	pool    *pgxpool.Pool
	rdb     *redis.Client
	repo    *job.Repository
	queue   *queue.Queue
	apiURL  string
	prov    provider.Provider
	opts    stackOptions
	metrics *metrics.Metrics
	logger  *slog.Logger
}

// stackOptions tunes a test stack. The zero value gives sensible defaults.
type stackOptions struct {
	// provider is the LLM the workers call. nil means the real mock LLM
	// server; a fakeProvider scripts failures and delays exactly.
	provider provider.Provider
	// visibilityTimeout before an un-heartbeated job is reclaimed. Tests
	// use a fraction of a second instead of the real default of 2 minutes.
	visibilityTimeout time.Duration
	// sweepAfter before a queued job is assumed lost and re-enqueued.
	sweepAfter time.Duration
	// noWorker starts no worker, so a test can set up a scenario first and
	// then call startWorker (or build one with newWorker) itself.
	noWorker bool
	// concurrency is how many jobs each worker runs at once (default 2).
	concurrency int
}

// newStack starts Postgres and Redis containers, applies migrations, and
// runs the API, the scheduler and (unless opts.noWorker) one worker
// in-process. Everything is torn down automatically when the test ends.
func newStack(t *testing.T, opts stackOptions) *stack {
	t.Helper() // failures are reported at the caller's line, not in here
	ctx := t.Context()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	if opts.visibilityTimeout == 0 {
		opts.visibilityTimeout = 2 * time.Second
	}
	if opts.sweepAfter == 0 {
		opts.sweepAfter = time.Minute
	}

	// --- Postgres ---
	pg, err := postgres.Run(ctx, "postgres:16-alpine",
		postgres.WithDatabase("relay"),
		postgres.WithUsername("relay"),
		postgres.WithPassword("relay"),
		postgres.BasicWaitStrategies(),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = pg.Terminate(context.Background()) })

	dsn, err := pg.ConnectionString(ctx, "sslmode=disable")
	require.NoError(t, err)
	pool, err := pgxpool.New(ctx, dsn)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	applyMigrations(t, pool)

	// --- Redis ---
	rdb := newRedis(t)

	repo := job.NewRepository(pool)
	q := queue.New(rdb)
	require.NoError(t, q.EnsureGroup(ctx))

	// --- LLM provider and API, each on a random local port ---
	prov := opts.provider
	if prov == nil {
		mock := httptest.NewServer(mockllm.NewHandler(mockllm.Config{Latency: 50 * time.Millisecond, TokensOut: 42}))
		t.Cleanup(mock.Close)
		prov = provider.NewMock(mock.URL, &http.Client{})
	}

	// One registry for the whole in-process stack, so tests can read what
	// the API, worker and scheduler recorded.
	m := metrics.New()
	m.Register(metrics.NewQueueCollector(q.Stats, logger))

	apiSrv := httptest.NewServer(api.New(api.Deps{
		Repo:    repo,
		Queue:   q,
		DB:      pool,
		Keys:    []config.APIKey{{ID: "tester", Secret: testAPIKey}, {ID: "other", Secret: "other-secret"}},
		Metrics: m,
		Logger:  logger,
	}).Routes())
	t.Cleanup(apiSrv.Close)

	s := &stack{pool: pool, rdb: rdb, repo: repo, queue: q, apiURL: apiSrv.URL, prov: prov, opts: opts, metrics: m, logger: logger}

	// --- Scheduler and worker, each in a background goroutine ---
	sched := scheduler.New(scheduler.Config{
		Repo:              repo,
		Queue:             q,
		Interval:          20 * time.Millisecond,
		VisibilityTimeout: opts.visibilityTimeout,
		SweepAfter:        opts.sweepAfter,
		Metrics:           m,
		Logger:            logger,
	})
	runInBackground(t, ctx, sched.Run)

	if !opts.noWorker {
		s.startWorker(t, "test-worker")
	}
	return s
}

// newWorker builds (but does not start) a worker for this stack.
func (s *stack) newWorker(name string, shutdownTimeout time.Duration) *worker.Worker {
	concurrency := s.opts.concurrency
	if concurrency == 0 {
		concurrency = 2
	}
	return worker.New(worker.Config{
		Name:              name,
		Concurrency:       concurrency,
		ProviderTimeout:   10 * time.Second,
		VisibilityTimeout: s.opts.visibilityTimeout,
		ShutdownTimeout:   shutdownTimeout,
		// Tiny delays so retry tests finish in milliseconds, not minutes.
		Retry:     retry.Policy{Base: 10 * time.Millisecond, Cap: 50 * time.Millisecond},
		Prices:    cost.DefaultTable(),
		Metrics:   s.metrics,
		Repo:      s.repo,
		Queue:     s.queue,
		Providers: []provider.Provider{s.prov},
		Logger:    s.logger,
	})
}

// startWorker runs a new worker until the test ends.
func (s *stack) startWorker(t *testing.T, name string) {
	t.Helper()
	runInBackground(t, t.Context(), s.newWorker(name, 5*time.Second).Run)
}

// newRedis starts a Redis container and returns a client for it.
func newRedis(t *testing.T) *redis.Client {
	t.Helper()
	ctx := t.Context()
	rc, err := tcredis.Run(ctx, "redis:7-alpine")
	require.NoError(t, err)
	t.Cleanup(func() { _ = rc.Terminate(context.Background()) })

	redisURL, err := rc.ConnectionString(ctx)
	require.NoError(t, err)
	opts, err := redis.ParseURL(redisURL)
	require.NoError(t, err)
	rdb := redis.NewClient(opts)
	t.Cleanup(func() { _ = rdb.Close() })
	return rdb
}

// runInBackground starts run in its own goroutine and, when the test ends,
// cancels it and waits for it to return.
func runInBackground(t *testing.T, ctx context.Context, run func(context.Context) error) {
	t.Helper()
	runCtx, cancel := context.WithCancel(ctx)
	// A channel is a typed pipe between goroutines. The background
	// goroutine sends run's result into `done`; cleanup receives from it,
	// which blocks until the goroutine has really stopped.
	done := make(chan error, 1)
	go func() { done <- run(runCtx) }()
	t.Cleanup(func() {
		cancel()
		require.NoError(t, <-done)
	})
}

// applyMigrations runs every *.up.sql file in ../migrations in name order,
// which is the same order golang-migrate uses.
func applyMigrations(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	files, err := filepath.Glob("../migrations/*.up.sql")
	require.NoError(t, err)
	require.NotEmpty(t, files, "no migrations found")
	sort.Strings(files)

	for _, f := range files {
		sql, err := os.ReadFile(f) //nolint:gosec // path comes from our own repo
		require.NoError(t, err)
		_, err = pool.Exec(t.Context(), string(sql))
		require.NoError(t, err, "apply %s", f)
	}
}
