package config

import (
	"log/slog"
	"testing"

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
				HTTPAddr:    ":8080",
				DatabaseURL: dbURL,
				RedisAddr:   "localhost:6379",
				LogLevel:    slog.LevelInfo,
			},
		},
		{
			name: "every value overridden",
			env: map[string]string{
				"RELAY_HTTP_ADDR":    ":9090",
				"RELAY_DATABASE_URL": dbURL,
				"RELAY_REDIS_ADDR":   "redis:6379",
				"RELAY_LOG_LEVEL":    "debug",
			},
			want: Config{
				HTTPAddr:    ":9090",
				DatabaseURL: dbURL,
				RedisAddr:   "redis:6379",
				LogLevel:    slog.LevelDebug,
			},
		},
		// TODO(me): add the failure cases. Each one only needs `name`, `env`
		// and `wantErr` (leave `want` empty). Suggested cases:
		//   1. RELAY_DATABASE_URL missing entirely      -> wantErr: "RELAY_DATABASE_URL is required"
		//   2. RELAY_DATABASE_URL set to ""             -> same error
		//   3. RELAY_LOG_LEVEL set to "loud"            -> wantErr: "RELAY_LOG_LEVEL"
		// Hint: look at how Load checks `!ok || dbURL == ""` to see why
		// cases 1 and 2 are different inputs that should give the same error.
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
