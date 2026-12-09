// Command mockllm runs a fake LLM server for testing.
//
// Settings (environment variables):
//
//	MOCK_ADDR        listen address        (default ":9000")
//	MOCK_LATENCY     time per request      (default "200ms")
//	MOCK_TOKENS_OUT  output tokens to report (default 150)
package main

import (
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"time"

	"github.com/hemampandey/relay/internal/mockllm"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "mockllm:", err)
		os.Exit(1)
	}
}

func run() error {
	addr := envOr("MOCK_ADDR", ":9000")

	latency, err := time.ParseDuration(envOr("MOCK_LATENCY", "200ms"))
	if err != nil {
		return fmt.Errorf("parse MOCK_LATENCY: %w", err)
	}
	tokensOut, err := strconv.Atoi(envOr("MOCK_TOKENS_OUT", "150"))
	if err != nil {
		return fmt.Errorf("parse MOCK_TOKENS_OUT: %w", err)
	}

	cfg := mockllm.Config{Latency: latency, TokensOut: tokensOut}
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	logger.Info("mockllm listening", "addr", addr, "latency", cfg.Latency.String(), "tokens_out", cfg.TokensOut)

	srv := &http.Server{Addr: addr, Handler: mockllm.NewHandler(cfg), ReadHeaderTimeout: 5 * time.Second}
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("listen on %s: %w", addr, err)
	}
	return nil
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
