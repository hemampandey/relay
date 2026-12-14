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
		// TODO(me): add two more forbidden transitions you think matter,
		// e.g. could a succeeded job ever be dead-lettered? Could a dead
		// job jump straight to running without being queued first?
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
