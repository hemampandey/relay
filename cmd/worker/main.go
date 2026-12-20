// Command worker runs jobs from the Redis queue.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"github.com/hemampandey/relay/internal/config"
	"github.com/hemampandey/relay/internal/job"
	"github.com/hemampandey/relay/internal/metrics"
	"github.com/hemampandey/relay/internal/provider"
	"github.com/hemampandey/relay/internal/queue"
	"github.com/hemampandey/relay/internal/ratelimit"
	"github.com/hemampandey/relay/internal/retry"
	"github.com/hemampandey/relay/internal/worker"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "worker:", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load(os.LookupEnv)
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	name := cfg.WorkerName
	if name == "" {
		// In Docker the hostname is the container ID, which is unique.
		// Adding the PID keeps two local `go run` processes apart too.
		host, _ := os.Hostname()
		name = fmt.Sprintf("%s-%d", host, os.Getpid())
	}

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: cfg.LogLevel}))

	// signal.NotifyContext returns a context that is cancelled when the
	// process gets Ctrl+C (SIGINT) or `docker stop` (SIGTERM). The worker
	// treats that as "stop taking new jobs, finish the current ones".
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := pgxpool.New(ctx, cfg.DatabaseURL)
	if err != nil {
		return fmt.Errorf("connect to postgres: %w", err)
	}
	defer pool.Close()

	rdb := redis.NewClient(&redis.Options{Addr: cfg.RedisAddr})
	defer func() { _ = rdb.Close() }()

	// One shared client whose connection pool fits the worker's concurrency
	// (see provider.NewHTTPClient for why the default is a bottleneck).
	httpClient := provider.NewHTTPClient(cfg.WorkerConcurrency)
	providers := []provider.Provider{provider.NewMock(cfg.MockLLMURL, httpClient)}
	if cfg.OpenAIAPIKey != "" {
		providers = append(providers, provider.NewOpenAI(cfg.OpenAIAPIKey, cfg.OpenAIBaseURL, httpClient))
	}

	limits := make(map[string]ratelimit.Limit, len(cfg.RateLimits))
	for name, l := range cfg.RateLimits {
		limits[name] = ratelimit.Limit{RequestsPerMinute: l.RequestsPerMinute, TokensPerMinute: l.TokensPerMinute}
	}

	m := metrics.New()
	go func() {
		if err := m.Serve(ctx, cfg.MetricsAddr, cfg.Pprof, logger); err != nil {
			logger.Error("metrics server stopped", "error", err)
		}
	}()

	w := worker.New(worker.Config{
		Name:               name,
		Concurrency:        cfg.WorkerConcurrency,
		ProviderTimeout:    cfg.ProviderTimeout,
		VisibilityTimeout:  cfg.VisibilityTimeout,
		ShutdownTimeout:    cfg.ShutdownTimeout,
		Retry:              retry.Policy{Base: cfg.RetryBase, Cap: cfg.RetryCap},
		Limiter:            ratelimit.New(rdb, limits, ratelimit.Config{}),
		OutputTokenReserve: cfg.OutputTokenReserve,
		Prices:             cfg.Prices,
		Metrics:            m,
		Repo:               job.NewRepository(pool),
		Queue:              queue.New(rdb),
		Providers:          providers,
		Logger:             logger,
	})
	return w.Run(ctx)
}
