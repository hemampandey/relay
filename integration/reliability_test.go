//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/hemampandey/relay/internal/job"
	"github.com/hemampandey/relay/internal/provider"
	"github.com/hemampandey/relay/internal/queue"
)

// fakeProvider is a scripted LLM: it fails its first `failFirst` calls with
// HTTP `status`, then succeeds. failFirst < 0 means "always fail". Each
// call takes `delay` (cut short if the caller's context is cancelled).
//
// It satisfies provider.Provider simply by having Name and Complete, which
// is how the worker can run against it without knowing it's a fake.
type fakeProvider struct {
	failFirst int32
	status    int
	delay     time.Duration
	// atomic.Int32 can be incremented safely from many goroutines at once,
	// without a mutex. The worker runs jobs concurrently, so a plain int
	// here would be a data race (and `go test -race` would catch it).
	calls atomic.Int32
}

func (f *fakeProvider) Name() string { return "mock" }

func (f *fakeProvider) Complete(ctx context.Context, _ provider.CompletionRequest) (provider.CompletionResponse, error) {
	n := f.calls.Add(1)
	select {
	case <-time.After(f.delay):
	case <-ctx.Done():
		return provider.CompletionResponse{}, ctx.Err()
	}
	if f.failFirst < 0 || n <= f.failFirst {
		return provider.CompletionResponse{}, &provider.StatusError{Provider: "mock", StatusCode: f.status, Body: "injected failure"}
	}
	return provider.CompletionResponse{Text: "ok", TokensIn: 1, TokensOut: 1}, nil
}

func TestRetryableFailureEventuallySucceeds(t *testing.T) {
	fake := &fakeProvider{failFirst: 2, status: http.StatusServiceUnavailable}
	s := newStack(t, stackOptions{provider: fake})

	id := s.submit(t, `{}`)
	j := s.waitForState(t, id, job.StateSucceeded)

	require.Equal(t, 3, j.Attempt, "two failures, then success on attempt 3")
	require.EqualValues(t, 3, fake.calls.Load())
	require.InDelta(t, 2, testutil.ToFloat64(s.metrics.JobRetries.WithLabelValues("mock", "server_error")), 0)
	require.Nil(t, j.LastError, "a success clears the previous error")
}

func TestNonRetryableErrorFailsImmediately(t *testing.T) {
	fake := &fakeProvider{failFirst: -1, status: http.StatusBadRequest}
	s := newStack(t, stackOptions{provider: fake})

	id := s.submit(t, `{}`)
	j := s.waitForState(t, id, job.StateDead)

	require.Equal(t, 1, j.Attempt, "a 400 is never retried")
	require.EqualValues(t, 1, fake.calls.Load())
	require.Contains(t, *j.LastError, "HTTP 400")
}

func TestExhaustedAttemptsGoToDLQ(t *testing.T) {
	fake := &fakeProvider{failFirst: -1, status: http.StatusInternalServerError}
	s := newStack(t, stackOptions{provider: fake})

	id := s.submit(t, `{"max_attempts": 3}`)
	j := s.waitForState(t, id, job.StateDead)
	require.Equal(t, 3, j.Attempt)
	require.Contains(t, *j.LastError, "HTTP 500")
	require.InDelta(t, 1, testutil.ToFloat64(s.metrics.JobsCompleted.WithLabelValues("dead")), 0)

	// It is listed by GET /v1/dlq...
	code, body := s.do(t, http.MethodGet, "/v1/dlq", testAPIKey, "")
	require.Equal(t, http.StatusOK, code)
	require.Contains(t, string(body), id)

	// ...and recorded on the dead-letter stream.
	n, err := s.rdb.XLen(t.Context(), queue.DLQStream).Result()
	require.NoError(t, err)
	require.EqualValues(t, 1, n)

	// Retrying from the DLQ gives it a fresh set of 3 attempts (4, 5, 6).
	code, body = s.do(t, http.MethodPost, "/v1/dlq/"+id+"/retry", testAPIKey, "")
	require.Equal(t, http.StatusAccepted, code, string(body))

	require.Eventually(t, func() bool {
		j, err := s.repo.Get(t.Context(), id)
		return err == nil && j.State == job.StateDead && j.Attempt == 6
	}, 15*time.Second, 50*time.Millisecond, "retried job should die again after attempt 6")
	require.EqualValues(t, 6, fake.calls.Load())

	// A job that isn't dead can't be retried from the DLQ.
	okID := s.submit(t, `{"run_at": "`+time.Now().Add(time.Hour).Format(time.RFC3339)+`"}`)
	code, _ = s.do(t, http.MethodPost, "/v1/dlq/"+okID+"/retry", testAPIKey, "")
	require.Equal(t, http.StatusConflict, code)
}

func TestDelayedJobWaitsForRunAt(t *testing.T) {
	s := newStack(t, stackOptions{})

	runAt := time.Now().Add(1500 * time.Millisecond)
	id := s.submit(t, `{"run_at": "`+runAt.Format(time.RFC3339Nano)+`"}`)

	// Shortly before run_at it must still be waiting. This is observed with
	// one clock (the test's), so clock differences can't affect it.
	time.Sleep(time.Until(runAt.Add(-300 * time.Millisecond)))
	j, err := s.repo.Get(t.Context(), id)
	require.NoError(t, err)
	require.Equal(t, job.StateScheduled, j.State, "job ran before its run_at")

	j = s.waitForState(t, id, job.StateSucceeded)

	// started_at comes from Postgres's clock (inside a Docker VM) while
	// runAt comes from this machine's clock. Two clocks always drift a
	// little, so allow some skew rather than demanding exact ordering.
	const clockSkew = 250 * time.Millisecond
	require.False(t, j.StartedAt.Before(runAt.Add(-clockSkew)), "job must not start before its run_at")
}

func TestCancelScheduledJob(t *testing.T) {
	fake := &fakeProvider{}
	s := newStack(t, stackOptions{provider: fake})

	id := s.submit(t, `{"run_at": "`+time.Now().Add(time.Second).Format(time.RFC3339Nano)+`"}`)

	code, body := s.do(t, http.MethodPost, "/v1/jobs/"+id+"/cancel", testAPIKey, "")
	require.Equal(t, http.StatusOK, code, string(body))

	// Cancelling twice is a conflict: a cancelled job is final.
	code, _ = s.do(t, http.MethodPost, "/v1/jobs/"+id+"/cancel", testAPIKey, "")
	require.Equal(t, http.StatusConflict, code)
	// Only the successful cancel is counted, not the rejected second one.
	require.InDelta(t, 1, testutil.ToFloat64(s.metrics.JobsCancelled), 0)

	// Wait past run_at: the scheduler must drop it instead of running it.
	require.Eventually(t, func() bool {
		n, err := s.rdb.ZCard(t.Context(), queue.DelayedKey).Result()
		return err == nil && n == 0
	}, 5*time.Second, 50*time.Millisecond, "scheduler should drop the cancelled job's entry")

	j, err := s.repo.Get(t.Context(), id)
	require.NoError(t, err)
	require.Equal(t, job.StateCancelled, j.State)
	require.Zero(t, fake.calls.Load(), "a cancelled job must never reach the provider")
}

// submit posts an llm.completion job. `extra` is a JSON object whose fields
// are added to the request, e.g. `{"max_attempts": 3}`.
func (s *stack) submit(t *testing.T, extra string) string {
	t.Helper()
	req := map[string]any{
		"type":     "llm.completion",
		"provider": "mock",
		"payload":  map[string]string{"model": "small", "prompt": "hello"},
	}
	require.NoError(t, json.Unmarshal([]byte(extra), &req))
	body, err := json.Marshal(req)
	require.NoError(t, err)

	code, resp := s.do(t, http.MethodPost, "/v1/jobs", testAPIKey, string(body))
	require.Equal(t, http.StatusAccepted, code, string(resp))

	var out struct {
		ID string `json:"id"`
	}
	require.NoError(t, json.Unmarshal(resp, &out))
	return out.ID
}

// waitForState polls until the job reaches `want` and returns it.
func (s *stack) waitForState(t *testing.T, id string, want job.State) job.Job {
	t.Helper()
	var last job.Job
	require.Eventually(t, func() bool {
		j, err := s.repo.Get(t.Context(), id)
		last = j
		return err == nil && j.State == want
	}, 10*time.Second, 50*time.Millisecond, fmt.Sprintf("job never reached %s", want))
	return last
}
