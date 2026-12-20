// Command scheduler promotes due jobs, reclaims jobs from dead workers, and
// re-enqueues jobs that never reached a stream.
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
	"github.com/hemampandey/relay/internal/queue"
	"github.com/hemampandey/relay/internal/scheduler"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "scheduler:", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load(os.LookupEnv)
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: cfg.LogLevel}))

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := pgxpool.New(ctx, cfg.DatabaseURL)
	if err != nil {
		return fmt.Errorf("connect to postgres: %w", err)
	}
	defer pool.Close()

	rdb := redis.NewClient(&redis.Options{Addr: cfg.RedisAddr})
	defer func() { _ = rdb.Close() }()

	q := queue.New(rdb)

	// The scheduler is the natural home for queue-wide gauges: there is
	// usually one of it, while workers come and go.
	m := metrics.New()
	m.Register(metrics.NewQueueCollector(q.Stats, logger))
	go func() {
		if err := m.Serve(ctx, cfg.MetricsAddr, cfg.Pprof, logger); err != nil {
			logger.Error("metrics server stopped", "error", err)
		}
	}()

	s := scheduler.New(scheduler.Config{
		Repo:              job.NewRepository(pool),
		Queue:             q,
		Metrics:           m,
		Interval:          cfg.SchedulerInterval,
		VisibilityTimeout: cfg.VisibilityTimeout,
		SweepAfter:        cfg.SweepAfter,
		Logger:            logger,
	})
	return s.Run(ctx)
}
