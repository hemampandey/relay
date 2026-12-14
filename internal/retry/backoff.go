// Package retry decides whether a failed job should be retried, and when.
package retry

import (
	"math/rand/v2"
	"time"
)

// Policy is an exponential backoff schedule: the waiting time doubles after
// every attempt (Base, 2×Base, 4×Base, ...) but never exceeds Cap.
type Policy struct {
	Base time.Duration // ceiling for the first retry, e.g. 1s
	Cap  time.Duration // largest possible wait, e.g. 5m
}

// Backoff returns how long to wait before retrying after `attempt` failed
// attempts (attempt starts at 1).
//
// It uses "full jitter": instead of waiting exactly Base×2^(attempt-1), it
// waits a uniformly random time between 0 and that value. If 1,000 jobs
// fail at the same moment (say the provider had a blip), fixed delays would
// make all 1,000 retry at the same moment too and hit the provider in a
// synchronised wave. Random delays spread them out.
func (p Policy) Backoff(attempt int) time.Duration {
	ceiling := p.Base
	// Double once per previous attempt, stopping at Cap. Doubling in a loop
	// (instead of computing Base << attempt) can never overflow.
	for i := 1; i < attempt && ceiling < p.Cap; i++ {
		ceiling *= 2
	}
	if ceiling > p.Cap {
		ceiling = p.Cap
	}
	if ceiling <= 0 {
		return 0
	}
	// rand.Int64N(n) returns a random number in [0, n). math/rand/v2's
	// top-level functions are safe to call from many goroutines at once.
	//nolint:gosec // G404: jitter needs spread, not unpredictability; crypto/rand is unnecessary here
	return time.Duration(rand.Int64N(int64(ceiling) + 1))
}

// Delay is the wait before the next attempt. It honours the provider's
// Retry-After hint when that is longer than our own backoff, but never
// waits longer than Cap.
func (p Policy) Delay(attempt int, retryAfter time.Duration) time.Duration {
	d := max(p.Backoff(attempt), retryAfter) // max is a Go built-in since 1.21
	return min(d, p.Cap)
}
