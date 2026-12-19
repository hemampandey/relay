package retry

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/hemampandey/relay/internal/provider"
)

func TestBackoffStaysWithinBounds(t *testing.T) {
	t.Parallel()
	p := Policy{Base: time.Second, Cap: 5 * time.Minute}

	// The upper bound for each attempt: 1s, 2s, 4s, ... capped at 5m.
	tests := []struct {
		attempt int
		ceiling time.Duration
	}{
		{1, 1 * time.Second},
		{2, 2 * time.Second},
		{3, 4 * time.Second},
		{9, 256 * time.Second},
		{10, 5 * time.Minute}, // 512s would exceed the cap
		{1000, 5 * time.Minute},
	}

	for _, tc := range tests {
		t.Run(fmt.Sprintf("attempt %d", tc.attempt), func(t *testing.T) {
			t.Parallel()
			// Jitter is random, so sample many times and check every result.
			for range 1000 {
				d := p.Backoff(tc.attempt)
				require.GreaterOrEqual(t, d, time.Duration(0))
				require.LessOrEqual(t, d, tc.ceiling)
			}
		})
	}
}

func TestBackoffIsActuallyRandom(t *testing.T) {
	t.Parallel()
	p := Policy{Base: time.Second, Cap: time.Minute}

	seen := map[time.Duration]bool{}
	for range 100 {
		seen[p.Backoff(5)] = true
	}
	// Without jitter every call would return the same value.
	require.Greater(t, len(seen), 50)
}

func TestDelayHonoursRetryAfterButNotBeyondCap(t *testing.T) {
	t.Parallel()
	p := Policy{Base: time.Millisecond, Cap: 10 * time.Second}

	require.GreaterOrEqual(t, p.Delay(1, 3*time.Second), 3*time.Second)
	require.Equal(t, 10*time.Second, p.Delay(1, time.Hour))
}

func TestClassify(t *testing.T) {
	t.Parallel()

	status := func(code int) error {
		// Wrapped once, as the worker would see it, to prove errors.As
		// looks through the wrapping.
		return fmt.Errorf("call provider: %w", &provider.StatusError{Provider: "mock", StatusCode: code})
	}

	tests := []struct {
		name      string
		err       error
		retryable bool
		reason    string
	}{
		{"429 rate limited", status(429), true, "rate_limited"},
		{"500 server error", status(500), true, "server_error"},
		{"503 unavailable", status(503), true, "server_error"},
		{"408 request timeout", status(408), true, "timeout"},
		{"400 bad request", status(400), false, "client_error"},
		{"401 unauthorised", status(401), false, "client_error"},
		{"our deadline expired", fmt.Errorf("call: %w", context.DeadlineExceeded), true, "timeout"},
		{"connection refused", errors.New("dial tcp: connection refused"), true, "network"},
		{"permanent", Permanent(errors.New("bad payload")), false, "permanent"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			d := Classify(tc.err)
			require.Equal(t, tc.retryable, d.Retryable)
			require.Equal(t, tc.reason, d.Reason)
		})
	}
}

func TestClassifyPassesOnRetryAfter(t *testing.T) {
	t.Parallel()
	err := &provider.StatusError{StatusCode: 429, RetryAfter: 7 * time.Second}
	require.Equal(t, 7*time.Second, Classify(err).RetryAfter)
}
