//go:build integration

package integration

import (
	"encoding/json"
	"net/http"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/hemampandey/relay/internal/cost"
	"github.com/hemampandey/relay/internal/job"
	"github.com/hemampandey/relay/internal/ratelimit"
)

// TestRateLimiterNeverExceedsLimitWith10Workers runs 10 goroutines (standing
// in for 10 workers) that all try to call the same provider as fast as they
// can for 3 seconds, sharing one Redis-backed limit.
//
// A token bucket allows a burst of `capacity` and then `rate` per second, so
// in ANY window of length T at most  capacity + rate*T  calls may start.
// The test records every allowed call's time and checks that bound for
// every 1-second window, not just the total.
func TestRateLimiterNeverExceedsLimitWith10Workers(t *testing.T) {
	rdb := newRedis(t)
	const (
		perMinute = 600.0 // 10 per second
		rate      = perMinute / 60
		burst     = time.Second
		capacity  = rate * 1 // burst of 1s => 10 calls
		workers   = 10
		duration  = 3 * time.Second
	)
	lim := ratelimit.New(rdb, map[string]ratelimit.Limit{"p": {RequestsPerMinute: perMinute}}, ratelimit.Config{Burst: burst})

	var (
		mu      sync.Mutex // guards allowed: 10 goroutines append to it
		allowed []time.Time
	)
	deadline := time.Now().Add(duration)
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for time.Now().Before(deadline) {
				if _, err := lim.Wait(t.Context(), "p", 1); err != nil {
					return
				}
				mu.Lock()
				allowed = append(allowed, time.Now())
				mu.Unlock()
			}
		})
	}
	wg.Wait()

	sort.Slice(allowed, func(i, j int) bool { return allowed[i].Before(allowed[j]) })
	total := len(allowed)
	// Goroutines already inside Wait at the deadline still get their token
	// afterwards, so measure the span the calls really covered.
	span := allowed[total-1].Sub(allowed[0])
	t.Logf("%d workers made %d calls over %s (limit: %.0f/s, burst %.0f)", workers, total, span.Round(time.Millisecond), rate, capacity)

	// Over the whole run: at most the burst plus what refilled meanwhile.
	maxTotal := int(capacity+rate*span.Seconds()) + 1
	require.LessOrEqual(t, total, maxTotal, "limit exceeded over the whole run")
	// And not wildly under it: the limiter must not just block everyone.
	require.GreaterOrEqual(t, total, int(rate*duration.Seconds())-5, "limiter is far too strict")

	// In every 1-second window starting at an allowed call. The small slack
	// covers the difference between Redis's clock (which the script uses)
	// and this process's clock (used to timestamp calls).
	maxPerWindow := int(capacity+rate*1) + 1
	for i, start := range allowed {
		n := 0
		for _, ts := range allowed[i:] {
			if ts.Sub(start) >= time.Second {
				break
			}
			n++
		}
		require.LessOrEqual(t, n, maxPerWindow, "more than %d calls in the second after %s", maxPerWindow, start)
	}
}

// TestAdaptiveLimiterHalvesOn429AndRecovers checks the AIMD rules.
func TestAdaptiveLimiterHalvesOn429AndRecovers(t *testing.T) {
	rdb := newRedis(t)
	ctx := t.Context()
	lim := ratelimit.New(rdb, map[string]ratelimit.Limit{"p": {RequestsPerMinute: 600}},
		ratelimit.Config{IncreaseStep: 0.1, DecreaseCooldown: 300 * time.Millisecond})

	f, err := lim.Factor(ctx, "p")
	require.NoError(t, err)
	require.InDelta(t, 1.0, f, 1e-9, "starts at the full rate")

	f, err = lim.OnRateLimited(ctx, "p")
	require.NoError(t, err)
	require.InDelta(t, 0.5, f, 1e-9, "a 429 halves the rate")

	// Many workers hitting the same burst of 429s must not each halve it.
	for range 5 {
		f, err = lim.OnRateLimited(ctx, "p")
		require.NoError(t, err)
	}
	require.InDelta(t, 0.5, f, 1e-9, "the cooldown stops repeated halving")

	time.Sleep(350 * time.Millisecond) // after the cooldown, a new 429 counts
	f, err = lim.OnRateLimited(ctx, "p")
	require.NoError(t, err)
	require.InDelta(t, 0.25, f, 1e-9)

	// Additive increase: +0.1 per success, never above 1.
	for range 3 {
		f, err = lim.OnSuccess(ctx, "p")
		require.NoError(t, err)
	}
	require.InDelta(t, 0.55, f, 1e-9)
	for range 20 {
		f, err = lim.OnSuccess(ctx, "p")
		require.NoError(t, err)
	}
	require.InDelta(t, 1.0, f, 1e-9, "recovers to the full rate and stops there")
}

// TestHalvedFactorHalvesThroughput checks the factor really changes how many
// calls get through, not just a number stored in Redis.
func TestHalvedFactorHalvesThroughput(t *testing.T) {
	rdb := newRedis(t)
	limits := map[string]ratelimit.Limit{"full": {RequestsPerMinute: 1200}, "halved": {RequestsPerMinute: 1200}}
	lim := ratelimit.New(rdb, limits, ratelimit.Config{Burst: 100 * time.Millisecond})
	_, err := lim.OnRateLimited(t.Context(), "halved")
	require.NoError(t, err)

	count := func(provider string) int {
		n := 0
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if _, err := lim.Wait(t.Context(), provider, 1); err == nil {
				n++
			}
		}
		return n
	}
	full, halved := count("full"), count("halved")
	t.Logf("calls in 2s: full rate %d, halved %d", full, halved)
	// 20/s vs 10/s over 2s is about 40 vs 20; allow some timing noise.
	require.InDelta(t, float64(full)/2, float64(halved), 5)
}

// TestHighPriorityJobsRunFirst queues normal jobs, then one high-priority
// job, then starts a single-slot worker: the high job must go first.
func TestHighPriorityJobsRunFirst(t *testing.T) {
	s := newStack(t, stackOptions{provider: &fakeProvider{}, noWorker: true, concurrency: 1})

	var normal []string
	for range 5 {
		normal = append(normal, s.submit(t, `{"priority": "normal"}`))
	}
	high := s.submit(t, `{"priority": "high"}`) // submitted last

	s.startWorker(t, "one-slot-worker")
	for _, id := range append(normal, high) {
		s.waitForState(t, id, job.StateSucceeded)
	}

	h, err := s.repo.Get(t.Context(), high)
	require.NoError(t, err)
	for _, id := range normal {
		n, err := s.repo.Get(t.Context(), id)
		require.NoError(t, err)
		require.True(t, h.StartedAt.Before(*n.StartedAt), "high-priority job must start before every normal one")
	}
}

// TestCostAppearsInJobResponse runs a job through the real mock LLM and
// checks the cost the API reports matches the price table.
func TestCostAppearsInJobResponse(t *testing.T) {
	s := newStack(t, stackOptions{})

	id := s.submit(t, `{"payload": {"model": "large", "prompt": "Generate 5 MCQs about photosynthesis"}}`)
	s.waitForState(t, id, job.StateSucceeded)

	code, body := s.do(t, http.MethodGet, "/v1/jobs/"+id, testAPIKey, "")
	require.Equal(t, http.StatusOK, code)
	var resp struct {
		TokensIn  int     `json:"tokens_in"`
		TokensOut int     `json:"tokens_out"`
		CostUSD   float64 `json:"cost_usd"`
	}
	require.NoError(t, json.Unmarshal(body, &resp))

	want, ok := cost.DefaultTable().Calculate("large", resp.TokensIn, resp.TokensOut)
	require.True(t, ok)
	require.Positive(t, resp.CostUSD)
	require.InDelta(t, want, resp.CostUSD, 1e-9)
	t.Logf("tokens in %d, out %d -> $%.6f", resp.TokensIn, resp.TokensOut, resp.CostUSD)
}
