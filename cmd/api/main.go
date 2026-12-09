// Command api runs Relay's HTTP API.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"github.com/hemampandey/relay/internal/api"
	"github.com/hemampandey/relay/internal/config"
	"github.com/hemampandey/relay/internal/job"
	"github.com/hemampandey/relay/internal/queue"
)

func main() {
	// main stays tiny: all real work happens in run, which returns an error
	// instead of calling os.Exit or log.Fatal deep inside the program.
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "api:", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load(os.LookupEnv)
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}
	if len(cfg.APIKeys) == 0 {
		return errors.New("RELAY_API_KEYS must contain at least one id:secret pair")
	}

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: cfg.LogLevel}))
	ctx := context.Background()

	// A pool keeps several Postgres connections open and lends them to
	// concurrent requests, instead of reconnecting for every query.
	pool, err := pgxpool.New(ctx, cfg.DatabaseURL)
	if err != nil {
		return fmt.Errorf("connect to postgres: %w", err)
	}
	defer pool.Close()

	rdb := redis.NewClient(&redis.Options{Addr: cfg.RedisAddr})
	defer func() { _ = rdb.Close() }()

	srv := &http.Server{
		Addr: cfg.HTTPAddr,
		Handler: api.New(api.Deps{
			Repo:   job.NewRepository(pool),
			Queue:  queue.New(rdb),
			DB:     pool,
			Keys:   cfg.APIKeys,
			Logger: logger,
		}).Routes(),
		// Without a header timeout, a client that sends headers very slowly
		// can hold a connection open forever (Slowloris).
		ReadHeaderTimeout: 5 * time.Second,
	}

	logger.Info("api listening", "addr", cfg.HTTPAddr)
	// ListenAndServe blocks until the server stops. ErrServerClosed is the
	// normal result of a clean shutdown, so it is not treated as a failure.
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("listen on %s: %w", cfg.HTTPAddr, err)
	}
	return nil
}
