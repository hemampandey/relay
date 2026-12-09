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

	timeout, err := time.ParseDuration(getOr(lookup, "RELAY_PROVIDER_TIMEOUT", "90s"))
	if err != nil || timeout <= 0 {
		return Config{}, fmt.Errorf("RELAY_PROVIDER_TIMEOUT must be a positive duration like 90s")
	}
	cfg.ProviderTimeout = timeout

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

// getOr returns the value of key, or def if the variable is unset or empty.
func getOr(lookup LookupFunc, key, def string) string {
	if v, ok := lookup(key); ok && v != "" {
		return v
	}
	return def
}
