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
	"github.com/hemampandey/relay/internal/job"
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
	pool   *pgxpool.Pool
	rdb    *redis.Client
	repo   *job.Repository
	apiURL string
}

// newStack starts Postgres and Redis containers, applies migrations, and
// runs the API, one worker and the scheduler in-process. Everything is torn
// down automatically when the test ends (t.Cleanup).
//
// prov is the LLM provider the worker uses. Pass nil for the real mock LLM
// server, or a fake (see fakeProvider) to script failures exactly.
func newStack(t *testing.T, prov provider.Provider) *stack {
	t.Helper() // failures are reported at the caller's line, not in here
	ctx := t.Context()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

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
	rc, err := tcredis.Run(ctx, "redis:7-alpine")
	require.NoError(t, err)
	t.Cleanup(func() { _ = rc.Terminate(context.Background()) })

	redisURL, err := rc.ConnectionString(ctx)
	require.NoError(t, err)
	opts, err := redis.ParseURL(redisURL)
	require.NoError(t, err)
	rdb := redis.NewClient(opts)
	t.Cleanup(func() { _ = rdb.Close() })

	repo := job.NewRepository(pool)
	q := queue.New(rdb)

	// --- LLM provider and API, each on a random local port ---
	if prov == nil {
		mock := httptest.NewServer(mockllm.NewHandler(mockllm.Config{Latency: 50 * time.Millisecond, TokensOut: 42}))
		t.Cleanup(mock.Close)
		prov = provider.NewMock(mock.URL, &http.Client{})
	}

	apiSrv := httptest.NewServer(api.New(api.Deps{
		Repo:   repo,
		Queue:  q,
		DB:     pool,
		Keys:   []config.APIKey{{ID: "tester", Secret: testAPIKey}, {ID: "other", Secret: "other-secret"}},
		Logger: logger,
	}).Routes())
	t.Cleanup(apiSrv.Close)

	// --- Worker, running in a background goroutine ---
	w := worker.New(worker.Config{
		Name:            "test-worker",
		Concurrency:     2,
		ProviderTimeout: 5 * time.Second,
		// Tiny delays so retry tests finish in milliseconds, not minutes.
		Retry:     retry.Policy{Base: 10 * time.Millisecond, Cap: 50 * time.Millisecond},
		Repo:      repo,
		Queue:     q,
		Providers: []provider.Provider{prov},
		Logger:    logger,
	})
	sched := scheduler.New(repo, q, 20*time.Millisecond, logger)

	runInBackground(t, ctx, w.Run)
	runInBackground(t, ctx, sched.Run)

	return &stack{pool: pool, rdb: rdb, repo: repo, apiURL: apiSrv.URL}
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
