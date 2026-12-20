//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/hemampandey/relay/internal/job"
	"github.com/hemampandey/relay/internal/queue"
)

// TestStuckJobIsReclaimed simulates a worker that takes a job and then
// dies (kill -9, power loss) without acknowledging it.
func TestStuckJobIsReclaimed(t *testing.T) {
	fake := &fakeProvider{}
	s := newStack(t, stackOptions{provider: fake, visibilityTimeout: 500 * time.Millisecond, noWorker: true})

	id := s.submit(t, `{}`)

	// The "crashed" worker: reads the message and starts the job, exactly
	// like a real worker would, then never does anything again.
	msgs, err := s.queue.Read(t.Context(), "crashed-worker", 1, time.Second)
	require.NoError(t, err)
	require.Len(t, msgs, 1)
	_, err = s.repo.MarkRunning(t.Context(), id)
	require.NoError(t, err)

	// A healthy worker can't see that message (it belongs to the crashed
	// consumer). Only the scheduler's reclaim can rescue the job.
	s.startWorker(t, "healthy-worker")
	j := s.waitForState(t, id, job.StateSucceeded)

	require.Equal(t, 2, j.Attempt, "attempt 1 died with the worker; attempt 2 succeeded")
	require.EqualValues(t, 1, fake.calls.Load(), "the crashed attempt never reached the provider")
	s.requireNothingPending(t)
	require.InDelta(t, 1, testutil.ToFloat64(s.metrics.JobsReclaimed), 0)
}

// TestHeartbeatKeepsLongJobAlive runs a job that takes 5x the visibility
// timeout. Without heartbeats the scheduler would reclaim it as "stuck"
// and a second worker goroutine would run it again.
func TestHeartbeatKeepsLongJobAlive(t *testing.T) {
	fake := &fakeProvider{delay: 2 * time.Second}
	s := newStack(t, stackOptions{provider: fake, visibilityTimeout: 400 * time.Millisecond})

	id := s.submit(t, `{}`)
	j := s.waitForState(t, id, job.StateSucceeded)

	require.Equal(t, 1, j.Attempt, "the job must not have been reclaimed")
	require.EqualValues(t, 1, fake.calls.Load(), "the provider must have been called once")
}

// TestGracefulShutdownFinishesInFlightJob stops a worker (like SIGTERM)
// while it is running a job. It must finish the job before exiting.
func TestGracefulShutdownFinishesInFlightJob(t *testing.T) {
	fake := &fakeProvider{delay: time.Second}
	s := newStack(t, stackOptions{provider: fake, noWorker: true})

	w := s.newWorker("draining-worker", 5*time.Second)
	ctx, stop := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()

	id := s.submit(t, `{}`)
	s.waitForState(t, id, job.StateRunning)

	stop() // the "SIGTERM"
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not stop within its shutdown timeout")
	}

	j, err := s.repo.Get(t.Context(), id)
	require.NoError(t, err)
	require.Equal(t, job.StateSucceeded, j.State, "the in-flight job must finish before the worker exits")
	s.requireNothingPending(t)
}

// TestShutdownDeadlineLeavesJobForReclaim: if a job can't finish within the
// shutdown deadline, the worker abandons it without recording a failure,
// and another worker picks it up through reclaiming.
func TestShutdownDeadlineLeavesJobForReclaim(t *testing.T) {
	fake := &fakeProvider{delay: 2 * time.Second}
	s := newStack(t, stackOptions{provider: fake, visibilityTimeout: 500 * time.Millisecond, noWorker: true})

	w := s.newWorker("impatient-worker", 200*time.Millisecond)
	ctx, stop := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()

	id := s.submit(t, `{}`)
	s.waitForState(t, id, job.StateRunning)
	stop()
	require.NoError(t, <-done)

	// The abandoned attempt must not be recorded as a failure. By now the
	// job is either still "running" or already reclaimed back to "queued"
	// (Run can take up to one XREADGROUP block to return), but never
	// "retrying" or "dead", and it has no error.
	j, err := s.repo.Get(t.Context(), id)
	require.NoError(t, err)
	require.Contains(t, []job.State{job.StateRunning, job.StateQueued}, j.State)
	require.Nil(t, j.LastError, "an abandoned job is not marked failed")

	s.startWorker(t, "rescuer")
	j = s.waitForState(t, id, job.StateSucceeded)
	require.Equal(t, 2, j.Attempt)
	require.EqualValues(t, 2, fake.calls.Load(), "the interrupted call, then the successful one")
}

// TestConcurrentIdempotentSubmitsCreateOneJob fires 20 identical requests
// with the same Idempotency-Key at the same instant.
func TestConcurrentIdempotentSubmitsCreateOneJob(t *testing.T) {
	s := newStack(t, stackOptions{})
	const n = 20
	body := `{"type":"llm.completion","provider":"mock","payload":{"model":"small","prompt":"hello"}}`
	key := map[string]string{"Idempotency-Key": "double-click-123"}

	type result struct {
		code     int
		id       string
		replayed bool
		err      error
	}
	results := make([]result, n)

	// All goroutines wait on `start`; closing it releases them together,
	// which makes the requests collide as closely as possible.
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			<-start
			code, hdr, resp, err := s.send(t.Context(), http.MethodPost, "/v1/jobs", testAPIKey, body, key)
			var out struct {
				ID string `json:"id"`
			}
			if err == nil {
				err = json.Unmarshal(resp, &out)
			}
			// Each goroutine writes only its own slot, so no lock is needed.
			results[i] = result{code: code, id: out.ID, replayed: hdr.Get("Idempotent-Replayed") == "true", err: err}
		})
	}
	close(start)
	wg.Wait()

	created := 0
	for _, r := range results {
		require.NoError(t, r.err)
		require.Equal(t, http.StatusAccepted, r.code)
		require.Equal(t, results[0].id, r.id, "every request must get the same job")
		if !r.replayed {
			created++
		}
	}
	require.Equal(t, 1, created, "exactly one request creates the job")

	var count int
	err := s.pool.QueryRow(t.Context(), `SELECT count(*) FROM jobs WHERE idempotency_key = 'double-click-123'`).Scan(&count)
	require.NoError(t, err)
	require.Equal(t, 1, count, "exactly one row in the database")

	// The same key with a different request is a client bug: 422.
	other := `{"type":"llm.completion","provider":"mock","payload":{"model":"small","prompt":"something else"}}`
	code, _, _, err := s.send(t.Context(), http.MethodPost, "/v1/jobs", testAPIKey, other, key)
	require.NoError(t, err)
	require.Equal(t, http.StatusUnprocessableEntity, code)

	// Keys are scoped per client: another client may use the same key.
	code, _, resp, err := s.send(t.Context(), http.MethodPost, "/v1/jobs", "other-secret", body, key)
	require.NoError(t, err)
	require.Equal(t, http.StatusAccepted, code)
	require.NotContains(t, string(resp), results[0].id)
}

// TestSweeperEnqueuesLostJob simulates the dual-write gap: the job was saved
// in Postgres but the API crashed before adding it to Redis.
func TestSweeperEnqueuesLostJob(t *testing.T) {
	s := newStack(t, stackOptions{sweepAfter: 300 * time.Millisecond})

	j, created, err := s.repo.Create(t.Context(), job.NewJob{
		APIKeyID:    "tester",
		Type:        job.TypeLLMCompletion,
		Provider:    "mock",
		Payload:     json.RawMessage(`{"model":"small","prompt":"lost"}`),
		Priority:    job.PriorityNormal,
		MaxAttempts: 3,
		State:       job.StateQueued,
	})
	require.NoError(t, err)
	require.True(t, created)
	// Deliberately no Enqueue: nothing in Redis knows about this job.

	s.waitForState(t, j.ID, job.StateSucceeded)
}

// requireNothingPending checks every job stream has no unacknowledged messages.
func (s *stack) requireNothingPending(t *testing.T) {
	t.Helper()
	for _, p := range []job.Priority{job.PriorityHigh, job.PriorityNormal} {
		pending, err := s.rdb.XPending(t.Context(), queue.StreamName(p), queue.GroupName).Result()
		require.NoError(t, err)
		require.Zero(t, pending.Count, "messages left pending on %s", p)
	}
}

// TestTrimKeepsUnfinishedMessages checks stream trimming deletes finished
// messages but never one that is still pending (it may need reclaiming).
func TestTrimKeepsUnfinishedMessages(t *testing.T) {
	s := newStack(t, stackOptions{provider: &fakeProvider{}, noWorker: true})
	stream := queue.StreamName(job.PriorityNormal)

	// One message delivered but never acknowledged (a "crashed" worker)...
	stuck := s.submit(t, `{}`)
	msgs, err := s.queue.Read(t.Context(), "crashed-worker", 1, time.Second)
	require.NoError(t, err)
	require.Len(t, msgs, 1)

	// ...then 5 jobs that finish normally.
	s.startWorker(t, "worker")
	for range 5 {
		s.waitForState(t, s.submit(t, `{}`), job.StateSucceeded)
	}

	require.NoError(t, s.queue.Trim(t.Context()))
	entries, err := s.rdb.XRange(t.Context(), stream, "-", "+").Result()
	require.NoError(t, err)
	require.Equal(t, msgs[0].ID, entries[0].ID, "the pending message must survive trimming")

	// Once it is reclaimed and finished, it can go too: after the next trim
	// at most the last-delivered entry remains.
	s.waitForState(t, stuck, job.StateSucceeded) // reclaimed after the visibility timeout
	require.Eventually(t, func() bool {
		if err := s.queue.Trim(t.Context()); err != nil {
			return false
		}
		n, err := s.rdb.XLen(t.Context(), stream).Result()
		return err == nil && n <= 1
	}, 10*time.Second, 100*time.Millisecond, "finished messages should be trimmed")
}

// TestRemoveStaleConsumers: a consumer with nothing pending that hasn't read
// for a while is removed; one still holding a message is kept.
func TestRemoveStaleConsumers(t *testing.T) {
	s := newStack(t, stackOptions{provider: &fakeProvider{}, noWorker: true})
	ctx := t.Context()

	// "holder" takes a message and keeps it pending; "gone" reads nothing.
	s.submit(t, `{}`)
	msgs, err := s.queue.Read(ctx, "holder", 1, time.Second)
	require.NoError(t, err)
	require.Len(t, msgs, 1)
	_, err = s.queue.Read(ctx, "gone", 1, 10*time.Millisecond)
	require.NoError(t, err)

	time.Sleep(300 * time.Millisecond)
	n, err := s.queue.RemoveStaleConsumers(ctx, 200*time.Millisecond)
	require.NoError(t, err)
	require.Positive(t, n)

	names := map[string]bool{}
	for _, p := range []job.Priority{job.PriorityHigh, job.PriorityNormal} {
		cs, err := s.rdb.XInfoConsumers(ctx, queue.StreamName(p), queue.GroupName).Result()
		require.NoError(t, err)
		for _, c := range cs {
			names[c.Name] = true
		}
	}
	require.True(t, names["holder"], "a consumer with a pending message must be kept")
	require.False(t, names["gone"], "an idle consumer with nothing pending is removed")
}
