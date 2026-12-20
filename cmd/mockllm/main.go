// Command mockllm runs a fake LLM server for testing.
//
// Settings (environment variables):
//
//	MOCK_ADDR            listen address                       (default ":9000")
//	MOCK_LATENCY         average time per request             (default "200ms")
//	MOCK_LATENCY_JITTER  standard deviation of the latency    (default "0s")
//	MOCK_TOKENS_OUT      output tokens to report              (default 150)
//	MOCK_ERROR_RATE      fraction of requests that get a 500  (default 0)
//	MOCK_429_RATE        fraction of requests that get a 429  (default 0)
//	MOCK_RETRY_AFTER     Retry-After sent with each 429       (default "1s")
//	MOCK_TIMEOUT_RATE    fraction of requests that hang       (default 0)
//	MOCK_RPM             real rate limit; above it, 429s      (default 0 = none)
//	MOCK_RECORD          log every request at GET /v1/requests (default false; tests only)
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

	// Collect every parse error instead of stopping at the first one.
	// errors.Join combines them into a single error (nil if all are nil).
	var errs []error
	cfg := mockllm.Config{
		Latency:           duration("MOCK_LATENCY", "200ms", &errs),
		LatencyJitter:     duration("MOCK_LATENCY_JITTER", "0s", &errs),
		TokensOut:         integer("MOCK_TOKENS_OUT", "150", &errs),
		ErrorRate:         rate("MOCK_ERROR_RATE", &errs),
		RateLimitRate:     rate("MOCK_429_RATE", &errs),
		RetryAfter:        duration("MOCK_RETRY_AFTER", "1s", &errs),
		TimeoutRate:       rate("MOCK_TIMEOUT_RATE", &errs),
		RequestsPerMinute: float64(integer("MOCK_RPM", "0", &errs)),
		RecordRequests:    envOr("MOCK_RECORD", "false") == "true",
	}
	if err := errors.Join(errs...); err != nil {
		return err
	}
	if cfg.ErrorRate+cfg.RateLimitRate+cfg.TimeoutRate > 1 {
		return errors.New("MOCK_ERROR_RATE + MOCK_429_RATE + MOCK_TIMEOUT_RATE must not exceed 1")
	}

	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	logger.Info("mockllm listening", "addr", addr,
		"latency", cfg.Latency.String(), "latency_jitter", cfg.LatencyJitter.String(),
		"error_rate", cfg.ErrorRate, "rate_limit_rate", cfg.RateLimitRate, "timeout_rate", cfg.TimeoutRate,
		"rpm", cfg.RequestsPerMinute)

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

// The helpers below take a pointer to the error slice (*[]error) so they can
// append to the caller's slice; a plain []error would be a copy.

func duration(key, def string, errs *[]error) time.Duration {
	d, err := time.ParseDuration(envOr(key, def))
	if err != nil || d < 0 {
		*errs = append(*errs, fmt.Errorf("%s must be a duration like 200ms", key))
	}
	return d
}

func integer(key, def string, errs *[]error) int {
	n, err := strconv.Atoi(envOr(key, def))
	if err != nil || n < 0 {
		*errs = append(*errs, fmt.Errorf("%s must be a non-negative integer", key))
	}
	return n
}

func rate(key string, errs *[]error) float64 {
	f, err := strconv.ParseFloat(envOr(key, "0"), 64)
	if err != nil || f < 0 || f > 1 {
		*errs = append(*errs, fmt.Errorf("%s must be between 0 and 1", key))
	}
	return f
}
