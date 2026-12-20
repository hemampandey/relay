// Package config loads Relay's settings from environment variables.
//
// Every binary (api, worker, scheduler) calls Load once in main and then
// passes the resulting Config down explicitly. Nothing reads os.Getenv
// anywhere else, so there is no hidden global state.
package config

import (
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/hemampandey/relay/internal/cost"
)

// Config holds every setting a Relay process needs. Each binary uses only
// the fields relevant to it.
type Config struct {
	// HTTPAddr is the address the API server listens on, e.g. ":8080".
	HTTPAddr string
	// DatabaseURL is the Postgres connection string. Required.
	DatabaseURL string
	// RedisAddr is the host:port of the Redis server.
	RedisAddr string
	// LogLevel controls which slog messages are printed (debug, info, warn, error).
	LogLevel slog.Level

	// APIKeys are the clients allowed to call the API (api only).
	APIKeys []APIKey

	// MockLLMURL is the base URL of the mock LLM server (worker only).
	MockLLMURL string
	// WorkerName identifies this worker in the Redis consumer group. If
	// empty, the worker picks a name from its hostname and process ID.
	WorkerName string
	// WorkerConcurrency is how many jobs one worker process runs at once.
	WorkerConcurrency int
	// ProviderTimeout is the longest a single LLM call may take.
	ProviderTimeout time.Duration
	// RetryBase and RetryCap shape the exponential backoff between attempts.
	RetryBase time.Duration
	RetryCap  time.Duration

	// SchedulerInterval is how often the scheduler does its housekeeping.
	SchedulerInterval time.Duration
	// VisibilityTimeout is how long a job's message may go without a
	// heartbeat before the scheduler reclaims it from its (presumed dead)
	// worker. Workers heartbeat 4 times per timeout, so it only needs to be
	// long enough to ride out a few missed heartbeats (e.g. a Redis blip).
	VisibilityTimeout time.Duration
	// SweepAfter is how long a job may sit in "queued" before the scheduler
	// assumes its stream message is missing and enqueues it again.
	SweepAfter time.Duration
	// ShutdownTimeout is how long a worker lets in-flight jobs finish after
	// SIGTERM, and how long the API lets open requests finish.
	ShutdownTimeout time.Duration

	// RateLimits are per-provider limits shared by all workers. A provider
	// that isn't listed is not limited.
	RateLimits map[string]RateLimit
	// OutputTokenReserve is how many output tokens the rate limiter books
	// for each call, since the real number is only known afterwards.
	OutputTokenReserve int
	// Prices maps model names to their cost per million tokens.
	Prices cost.Table

	// OpenAIAPIKey enables the OpenAI provider when set. It is a secret:
	// never log it.
	OpenAIAPIKey string
	// OpenAIBaseURL lets the OpenAI provider point at any compatible server.
	OpenAIBaseURL string

	// MetricsAddr is the internal port where every process serves /metrics
	// (and pprof, if enabled). The API also serves /metrics on HTTPAddr.
	MetricsAddr string
	// Pprof enables Go's profiler on MetricsAddr. Off by default.
	Pprof bool
}

// RateLimit is one provider's limit. 0 means "unlimited" for that dimension.
type RateLimit struct {
	RequestsPerMinute float64
	TokensPerMinute   float64
}

// Providers lists the LLM providers this deployment can use. The mock is
// always available; OpenAI only when an API key is configured.
func (c Config) Providers() []string {
	p := []string{"mock"}
	if c.OpenAIAPIKey != "" {
		p = append(p, "openai")
	}
	return p
}

// APIKey pairs a public client identifier with its secret key. Only the ID
// is ever stored in the database or written to logs.
type APIKey struct {
	ID     string
	Secret string
}

// LookupFunc has the same signature as os.LookupEnv. Production code passes
// os.LookupEnv; tests pass a function backed by a map, so they never touch
// the real process environment and can safely run in parallel.
type LookupFunc func(key string) (value string, ok bool)

// Load builds a Config from environment variables, applying defaults for
// optional settings. It returns an error if a required variable is missing
// or a value cannot be parsed.
func Load(lookup LookupFunc) (Config, error) {
	cfg := Config{
		HTTPAddr:   getOr(lookup, "RELAY_HTTP_ADDR", ":8080"),
		RedisAddr:  getOr(lookup, "RELAY_REDIS_ADDR", "localhost:6379"),
		MockLLMURL: getOr(lookup, "RELAY_MOCKLLM_URL", "http://localhost:9000"),
		WorkerName: getOr(lookup, "RELAY_WORKER_NAME", ""),
		// 2112 is a conventional port for Prometheus exporters.
		MetricsAddr: getOr(lookup, "RELAY_METRICS_ADDR", ":2112"),
	}

	dbURL, ok := lookup("RELAY_DATABASE_URL")
	if !ok || dbURL == "" {
		return Config{}, errors.New("RELAY_DATABASE_URL is required")
	}
	cfg.DatabaseURL = dbURL

	// slog.Level knows how to parse "debug", "info", "warn" and "error".
	level := getOr(lookup, "RELAY_LOG_LEVEL", "info")
	if err := cfg.LogLevel.UnmarshalText([]byte(level)); err != nil {
		// %w wraps the original error so callers can still inspect it
		// with errors.Is / errors.As, while we add context about which
		// variable was wrong.
		return Config{}, fmt.Errorf("parse RELAY_LOG_LEVEL: %w", err)
	}

	keys, err := parseAPIKeys(getOr(lookup, "RELAY_API_KEYS", ""))
	if err != nil {
		return Config{}, fmt.Errorf("parse RELAY_API_KEYS: %w", err)
	}
	cfg.APIKeys = keys

	concurrency, err := strconv.Atoi(getOr(lookup, "RELAY_WORKER_CONCURRENCY", "4"))
	if err != nil || concurrency < 1 {
		return Config{}, fmt.Errorf("RELAY_WORKER_CONCURRENCY must be a positive integer")
	}
	cfg.WorkerConcurrency = concurrency

	// A table of the duration settings: each entry says which variable to
	// read, its default, and which Config field receives the value.
	durations := []struct {
		key  string
		def  string
		dest *time.Duration // a pointer, so the loop can write into cfg
	}{
		{"RELAY_PROVIDER_TIMEOUT", "90s", &cfg.ProviderTimeout},
		{"RELAY_RETRY_BASE", "1s", &cfg.RetryBase},
		{"RELAY_RETRY_CAP", "5m", &cfg.RetryCap},
		{"RELAY_SCHEDULER_INTERVAL", "500ms", &cfg.SchedulerInterval},
		{"RELAY_VISIBILITY_TIMEOUT", "2m", &cfg.VisibilityTimeout},
		{"RELAY_SWEEP_AFTER", "10m", &cfg.SweepAfter},
		{"RELAY_SHUTDOWN_TIMEOUT", "30s", &cfg.ShutdownTimeout},
	}
	for _, d := range durations {
		v, err := time.ParseDuration(getOr(lookup, d.key, d.def))
		if err != nil || v <= 0 {
			return Config{}, fmt.Errorf("%s must be a positive duration like %s", d.key, d.def)
		}
		*d.dest = v // write through the pointer into cfg's field
	}
	if cfg.RetryCap < cfg.RetryBase {
		return Config{}, errors.New("RELAY_RETRY_CAP must not be smaller than RELAY_RETRY_BASE")
	}

	limits, err := parseRateLimits(getOr(lookup, "RELAY_RATE_LIMITS", ""))
	if err != nil {
		return Config{}, fmt.Errorf("parse RELAY_RATE_LIMITS: %w", err)
	}
	cfg.RateLimits = limits

	reserve, err := strconv.Atoi(getOr(lookup, "RELAY_OUTPUT_TOKEN_RESERVE", "256"))
	if err != nil || reserve < 0 {
		return Config{}, errors.New("RELAY_OUTPUT_TOKEN_RESERVE must be a non-negative integer")
	}
	cfg.OutputTokenReserve = reserve

	prices, err := cost.ParseTable(cost.DefaultTable(), getOr(lookup, "RELAY_PRICES", ""))
	if err != nil {
		return Config{}, fmt.Errorf("parse RELAY_PRICES: %w", err)
	}
	cfg.Prices = prices

	pprofOn, err := strconv.ParseBool(getOr(lookup, "RELAY_PPROF", "false"))
	if err != nil {
		return Config{}, errors.New("RELAY_PPROF must be true or false")
	}
	cfg.Pprof = pprofOn

	cfg.OpenAIAPIKey = getOr(lookup, "RELAY_OPENAI_API_KEY", "")
	cfg.OpenAIBaseURL = getOr(lookup, "RELAY_OPENAI_BASE_URL", "https://api.openai.com/v1")

	return cfg, nil
}

// parseAPIKeys parses "id1:secret1,id2:secret2". An empty string gives no keys.
func parseAPIKeys(s string) ([]APIKey, error) {
	if s == "" {
		return nil, nil
	}
	var keys []APIKey
	for _, pair := range strings.Split(s, ",") {
		// strings.Cut splits on the first ":" and reports whether it found one.
		id, secret, found := strings.Cut(strings.TrimSpace(pair), ":")
		if !found || id == "" || secret == "" {
			return nil, fmt.Errorf("entry %q must look like id:secret", id)
		}
		keys = append(keys, APIKey{ID: id, Secret: secret})
	}
	return keys, nil
}

// parseRateLimits parses "provider:rpm:tpm,provider:rpm:tpm",
// e.g. "openai:500:200000". Use 0 for "no limit" in either position.
func parseRateLimits(s string) (map[string]RateLimit, error) {
	limits := map[string]RateLimit{}
	if s == "" {
		return limits, nil
	}
	for _, entry := range strings.Split(s, ",") {
		parts := strings.Split(strings.TrimSpace(entry), ":")
		if len(parts) != 3 || parts[0] == "" {
			return nil, fmt.Errorf("entry %q must look like provider:requests_per_minute:tokens_per_minute", entry)
		}
		rpm, errR := strconv.ParseFloat(parts[1], 64)
		tpm, errT := strconv.ParseFloat(parts[2], 64)
		if errR != nil || errT != nil || rpm < 0 || tpm < 0 {
			return nil, fmt.Errorf("entry %q must use non-negative numbers", entry)
		}
		limits[parts[0]] = RateLimit{RequestsPerMinute: rpm, TokensPerMinute: tpm}
	}
	return limits, nil
}

// getOr returns the value of key, or def if the variable is unset or empty.
func getOr(lookup LookupFunc, key, def string) string {
	if v, ok := lookup(key); ok && v != "" {
		return v
	}
	return def
}
