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
)

// Config holds every setting a Relay process needs.
type Config struct {
	// HTTPAddr is the address the API server listens on, e.g. ":8080".
	HTTPAddr string
	// DatabaseURL is the Postgres connection string. Required.
	DatabaseURL string
	// RedisAddr is the host:port of the Redis server.
	RedisAddr string
	// LogLevel controls which slog messages are printed (debug, info, warn, error).
	LogLevel slog.Level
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
		HTTPAddr:  getOr(lookup, "RELAY_HTTP_ADDR", ":8080"),
		RedisAddr: getOr(lookup, "RELAY_REDIS_ADDR", "localhost:6379"),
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

	return cfg, nil
}

// getOr returns the value of key, or def if the variable is unset or empty.
func getOr(lookup LookupFunc, key, def string) string {
	if v, ok := lookup(key); ok && v != "" {
		return v
	}
	return def
}
