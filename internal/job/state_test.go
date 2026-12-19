package job

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCanTransition(t *testing.T) {
	t.Parallel()

	tests := []struct {
		from, to State
		allowed  bool
	}{
		// The normal path.
		{StateQueued, StateRunning, true},
		{StateRunning, StateSucceeded, true},
		// Retries and the dead-letter queue.
		{StateRunning, StateRetrying, true},
		{StateRetrying, StateQueued, true},
		{StateRunning, StateDead, true},
		{StateDead, StateQueued, true},
		// Crash recovery: a job whose worker vanished goes back to the queue.
		{StateRunning, StateQueued, true},
		// Delayed jobs and cancellation.
		{StateScheduled, StateQueued, true},
		{StateQueued, StateCancelled, true},
		{StateScheduled, StateCancelled, true},

		// Forbidden: a job can't skip running, or be cancelled mid-run.
		{StateQueued, StateSucceeded, false},
		{StateRunning, StateCancelled, false},
		// Forbidden: final states are final.
		{StateSucceeded, StateRunning, false},
		{StateCancelled, StateQueued, false},
		// Forbidden: a finished job can't be dead-lettered after the fact,
		// e.g. by a stale worker reporting an old attempt's failure.
		{StateSucceeded, StateDead, false},
		// Forbidden: a dead job must go back through the queue to run again.
		{StateDead, StateRunning, false},
	}

	for _, tc := range tests {
		t.Run(string(tc.from)+"->"+string(tc.to), func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tc.allowed, CanTransition(tc.from, tc.to))
		})
	}
}

func TestEveryStateHasAnEntry(t *testing.T) {
	t.Parallel()
	all := []State{StateScheduled, StateQueued, StateRunning, StateRetrying, StateSucceeded, StateDead, StateCancelled}
	for _, s := range all {
		_, ok := transitions[s]
		require.True(t, ok, "state %q missing from transitions map", s)
	}
}

func TestSourcesOf(t *testing.T) {
	t.Parallel()
	require.ElementsMatch(t, []string{"queued", "scheduled", "retrying"}, sourcesOf(StateCancelled))
}
