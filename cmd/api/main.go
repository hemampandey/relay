// Command api runs Relay's HTTP API.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"github.com/hemampandey/relay/internal/api"
	"github.com/hemampandey/relay/internal/config"
	"github.com/hemampandey/relay/internal/job"
	"github.com/hemampandey/relay/internal/metrics"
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

	// Cancelled on Ctrl+C or `docker stop`.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// A pool keeps several Postgres connections open and lends them to
	// concurrent requests, instead of reconnecting for every query.
	pool, err := pgxpool.New(ctx, cfg.DatabaseURL)
	if err != nil {
		return fmt.Errorf("connect to postgres: %w", err)
	}
	defer pool.Close()

	rdb := redis.NewClient(&redis.Options{Addr: cfg.RedisAddr})
	defer func() { _ = rdb.Close() }()

	// The API's /metrics is on its main port; this internal server adds
	// pprof (when enabled) without exposing it on the public port.
	m := metrics.New()
	go func() {
		if err := m.Serve(ctx, cfg.MetricsAddr, cfg.Pprof, logger); err != nil {
			logger.Error("internal metrics server stopped", "error", err)
		}
	}()

	srv := &http.Server{
		Addr: cfg.HTTPAddr,
		Handler: api.New(api.Deps{
			Repo:      job.NewRepository(pool),
			Queue:     queue.New(rdb),
			DB:        pool,
			Keys:      cfg.APIKeys,
			Providers: cfg.Providers(),
			Metrics:   m,
			Logger:    logger,
		}).Routes(),
		// Without a header timeout, a client that sends headers very slowly
		// can hold a connection open forever (Slowloris).
		ReadHeaderTimeout: 5 * time.Second,
	}

	// ListenAndServe blocks until the server stops, so it runs in its own
	// goroutine while this one waits for a shutdown signal. The buffered
	// channel (capacity 1) lets the goroutine send its error and exit even
	// if nobody is receiving at that moment.
	serveErr := make(chan error, 1)
	go func() {
		logger.Info("api listening", "addr", cfg.HTTPAddr)
		serveErr <- srv.ListenAndServe()
	}()

	select {
	case err := <-serveErr:
		// The server stopped on its own, e.g. the port was already in use.
		return fmt.Errorf("listen on %s: %w", cfg.HTTPAddr, err)
	case <-ctx.Done():
	}

	// Shutdown stops accepting new connections and waits for in-flight
	// requests to finish, up to the deadline.
	logger.Info("shutting down: finishing open requests", "deadline", cfg.ShutdownTimeout.String())
	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		return fmt.Errorf("shutdown: %w", err)
	}
	logger.Info("api stopped cleanly")
	return nil
}
