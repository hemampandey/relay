package config

import (
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// lookupFrom turns a map into a LookupFunc, so each test case can describe
// its environment as plain data.
func lookupFrom(env map[string]string) LookupFunc {
	return func(key string) (string, bool) {
		v, ok := env[key]
		return v, ok
	}
}

func TestLoad(t *testing.T) {
	t.Parallel()

	const dbURL = "postgres://localhost:5432/relay"

	// Table-driven test: each entry is one scenario. Adding a case means
	// adding data, not copying test code.
	tests := []struct {
		name    string
		env     map[string]string
		want    Config
		wantErr string // non-empty means we expect an error containing this text
	}{
		{
			name: "defaults applied when only required vars are set",
			env:  map[string]string{"RELAY_DATABASE_URL": dbURL},
			want: Config{
				HTTPAddr:          ":8080",
				DatabaseURL:       dbURL,
				RedisAddr:         "localhost:6379",
				LogLevel:          slog.LevelInfo,
				MockLLMURL:        "http://localhost:9000",
				WorkerConcurrency: 4,
				ProviderTimeout:   90 * time.Second,
				RetryBase:         time.Second,
				RetryCap:          5 * time.Minute,
				SchedulerInterval: 500 * time.Millisecond,
				VisibilityTimeout: 2 * time.Minute,
				SweepAfter:        10 * time.Minute,
				ShutdownTimeout:   30 * time.Second,
			},
		},
		{
			name: "every value overridden",
			env: map[string]string{
				"RELAY_HTTP_ADDR":          ":9090",
				"RELAY_DATABASE_URL":       dbURL,
				"RELAY_REDIS_ADDR":         "redis:6379",
				"RELAY_LOG_LEVEL":          "debug",
				"RELAY_API_KEYS":           "alice:s1, bob:s2",
				"RELAY_MOCKLLM_URL":        "http://mockllm:9000",
				"RELAY_WORKER_NAME":        "worker-a",
				"RELAY_WORKER_CONCURRENCY": "8",
				"RELAY_PROVIDER_TIMEOUT":   "30s",
				"RELAY_RETRY_BASE":         "2s",
				"RELAY_RETRY_CAP":          "1m",
				"RELAY_SCHEDULER_INTERVAL": "1s",
				"RELAY_VISIBILITY_TIMEOUT": "1m",
				"RELAY_SWEEP_AFTER":        "5m",
				"RELAY_SHUTDOWN_TIMEOUT":   "20s",
			},
			want: Config{
				HTTPAddr:          ":9090",
				DatabaseURL:       dbURL,
				RedisAddr:         "redis:6379",
				LogLevel:          slog.LevelDebug,
				APIKeys:           []APIKey{{ID: "alice", Secret: "s1"}, {ID: "bob", Secret: "s2"}},
				MockLLMURL:        "http://mockllm:9000",
				WorkerName:        "worker-a",
				WorkerConcurrency: 8,
				ProviderTimeout:   30 * time.Second,
				RetryBase:         2 * time.Second,
				RetryCap:          time.Minute,
				SchedulerInterval: time.Second,
				VisibilityTimeout: time.Minute,
				SweepAfter:        5 * time.Minute,
				ShutdownTimeout:   20 * time.Second,
			},
		},
		{
			// The key is not in the map at all, so lookup returns ok == false.
			name:    "missing database URL",
			env:     map[string]string{},
			wantErr: "RELAY_DATABASE_URL is required",
		},
		{
			// The key exists but is empty, so ok == true and dbURL == "".
			// Load must reject this too, which is why it checks both.
			name:    "empty database URL",
			env:     map[string]string{"RELAY_DATABASE_URL": ""},
			wantErr: "RELAY_DATABASE_URL is required",
		},
		{
			// The database URL is valid on purpose: without it, Load would
			// fail on the URL first and never reach the log-level check.
			name: "invalid log level",
			env: map[string]string{
				"RELAY_DATABASE_URL": dbURL,
				"RELAY_LOG_LEVEL":    "loud",
			},
			wantErr: "RELAY_LOG_LEVEL",
		},
		{
			name: "API key without a secret",
			env: map[string]string{
				"RELAY_DATABASE_URL": dbURL,
				"RELAY_API_KEYS":     "alice",
			},
			wantErr: "RELAY_API_KEYS",
		},
		{
			name: "zero worker concurrency",
			env: map[string]string{
				"RELAY_DATABASE_URL":       dbURL,
				"RELAY_WORKER_CONCURRENCY": "0",
			},
			wantErr: "RELAY_WORKER_CONCURRENCY",
		},
		{
			name: "retry cap below base",
			env: map[string]string{
				"RELAY_DATABASE_URL": dbURL,
				"RELAY_RETRY_BASE":   "10s",
				"RELAY_RETRY_CAP":    "1s",
			},
			wantErr: "RELAY_RETRY_CAP",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			got, err := Load(lookupFrom(tc.env))
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}
