package job

import "slices"

// transitions is Relay's state machine: for each state, the states a job
// may move to next. Anything not listed is forbidden.
//
//	scheduled ─► queued ─► running ─► succeeded
//	    │          │          ├─► retrying ─► queued
//	    │          │          ├─► dead ─► queued   (manual retry from the DLQ)
//	    │          │          └─► queued           (worker lost; job reclaimed)
//	    └──────────┴─► cancelled   (also from retrying)
//
// Two layers enforce it:
//   - The API calls CanTransition to give clients a clear 409 error.
//   - Every UPDATE in repository.go has a matching WHERE state = ... clause,
//     which is what makes it safe when two processes race.
var transitions = map[State][]State{
	StateScheduled: {StateQueued, StateCancelled},
	StateQueued:    {StateRunning, StateCancelled},
	StateRunning:   {StateSucceeded, StateRetrying, StateDead, StateQueued},
	StateRetrying:  {StateQueued, StateCancelled},
	StateDead:      {StateQueued},
	StateSucceeded: {}, // final
	StateCancelled: {}, // final
}

// CanTransition reports whether a job may move from one state to another.
func CanTransition(from, to State) bool {
	return slices.Contains(transitions[from], to)
}

// sourcesOf returns every state that may move to `to`, as plain strings
// ready to pass to Postgres as a text[] parameter.
func sourcesOf(to State) []string {
	var out []string
	for from, next := range transitions {
		if slices.Contains(next, to) {
			out = append(out, string(from))
		}
	}
	return out
}
