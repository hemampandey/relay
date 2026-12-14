// Package worker takes job IDs off the queue and runs the jobs.
package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/hemampandey/relay/internal/job"
	"github.com/hemampandey/relay/internal/provider"
	"github.com/hemampandey/relay/internal/queue"
	"github.com/hemampandey/relay/internal/retry"
)

// readBlock is how long one XREADGROUP call waits for a message before
// returning empty-handed. It also bounds how long a loop takes to notice
// that it should stop.
const readBlock = 2 * time.Second

// Worker runs jobs from the queue.
type Worker struct {
	name            string
	concurrency     int
	providerTimeout time.Duration
	retry           retry.Policy
	repo            *job.Repository
	queue           *queue.Queue
	providers       map[string]provider.Provider
	logger          *slog.Logger
}

// Config lists everything New needs.
type Config struct {
	Name            string // unique consumer name in the Redis group
	Concurrency     int    // jobs this process runs at the same time
	ProviderTimeout time.Duration
	Retry           retry.Policy // backoff between attempts
	Repo            *job.Repository
	Queue           *queue.Queue
	Providers       []provider.Provider
	Logger          *slog.Logger
}

// New returns a Worker built from cfg.
func New(cfg Config) *Worker {
	providers := make(map[string]provider.Provider, len(cfg.Providers))
	for _, p := range cfg.Providers {
		providers[p.Name()] = p
	}
	return &Worker{
		name:            cfg.Name,
		concurrency:     cfg.Concurrency,
		providerTimeout: cfg.ProviderTimeout,
		retry:           cfg.Retry,
		repo:            cfg.Repo,
		queue:           cfg.Queue,
		providers:       providers,
		logger:          cfg.Logger.With("worker", cfg.Name),
	}
}

// Run processes jobs until ctx is cancelled, then waits for the loops to
// return.
//
// It starts `concurrency` goroutines. A goroutine is a function running
// concurrently with the rest of the program; it costs a few KB of memory,
// so thousands are fine. Each goroutine runs its own read-process loop.
func (w *Worker) Run(ctx context.Context) error {
	if err := w.queue.EnsureGroup(ctx); err != nil {
		return err
	}
	w.logger.Info("worker started", "concurrency", w.concurrency)

	// A WaitGroup counts running goroutines. wg.Go starts a goroutine and
	// adds it to the count; wg.Wait blocks until every one has returned.
	// Without it, Run would return while loops were still mid-job.
	var wg sync.WaitGroup
	for range w.concurrency {
		wg.Go(func() { w.loop(ctx) })
	}
	wg.Wait()

	w.logger.Info("worker stopped")
	return nil
}

// loop reads and handles messages until ctx is cancelled.
func (w *Worker) loop(ctx context.Context) {
	// ctx.Err() becomes non-nil once the context is cancelled (e.g. the
	// process received SIGTERM), which ends the loop.
	for ctx.Err() == nil {
		msgs, err := w.queue.Read(ctx, w.name, 1, readBlock)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			w.logger.Error("read from queue failed", "error", err)
			sleep(ctx, time.Second) // don't spin if Redis is down
			continue
		}
		for _, m := range msgs {
			w.handle(ctx, m)
		}
	}
}

// handle runs one job and acknowledges its message.
//
// Delivery is at-least-once: the message is acknowledged only AFTER the
// job's final state is saved. If this process crashes anywhere before the
// XACK, the message stays pending in Redis and (from Phase 3) is reclaimed
// by another worker, so the job may run twice but is never lost.
func (w *Worker) handle(ctx context.Context, m queue.Message) {
	log := w.logger.With("job_id", m.JobID)

	j, err := w.repo.MarkRunning(ctx, m.JobID)
	switch {
	case errors.Is(err, job.ErrNotClaimable), errors.Is(err, job.ErrNotFound):
		// Already taken, finished, or never existed. There is nothing to
		// do, so acknowledge the message to stop it being redelivered.
		log.Info("skipping message: job not queued", "reason", err)
		w.ack(ctx, m, log)
		return
	case err != nil:
		// Database trouble. Leave the message unacknowledged so the job
		// is retried later rather than lost.
		log.Error("claim job failed", "error", err)
		return
	}
	log = log.With("attempt", j.Attempt)
	log.Info("job started")

	resp, runErr := w.run(ctx, j)

	if ctx.Err() != nil {
		// We are shutting down and the call was cut short. That is not the
		// job's fault, so don't record a failure. Leave the message
		// unacknowledged for another worker to pick up.
		// (Phase 3: reclaiming must also handle jobs left in "running".)
		log.Warn("shutdown interrupted job; leaving it unacknowledged")
		return
	}

	if runErr == nil {
		result, _ := json.Marshal(job.CompletionResult{Text: resp.Text})
		err = w.repo.MarkSucceeded(ctx, j.ID, j.Attempt, result, resp.TokensIn, resp.TokensOut)
	} else {
		err = w.fail(ctx, j, runErr, log)
	}

	switch {
	case errors.Is(err, job.ErrStaleAttempt):
		// A newer attempt owns this job now; our result was rightly
		// discarded. Acknowledge so this delivery isn't processed again.
		log.Warn("result discarded: attempt is stale")
	case err != nil:
		// Couldn't save the outcome. Don't ACK: leaving the message pending
		// is what keeps the job from being lost.
		log.Error("save job outcome failed", "error", err)
		return
	case runErr == nil:
		log.Info("job succeeded")
	}
	w.ack(ctx, m, log)
}

// fail decides what happens after a failed attempt: retry later, or give
// up and dead-letter the job.
func (w *Worker) fail(ctx context.Context, j job.Job, runErr error, log *slog.Logger) error {
	d := retry.Classify(runErr)
	log = log.With("error", runErr, "reason", d.Reason)

	if d.Retryable && j.Attempt < j.MaxAttempts {
		delay := w.retry.Delay(j.Attempt, d.RetryAfter)
		runAt := time.Now().Add(delay)
		log.Warn("attempt failed; will retry", "retry_in", delay.String())

		// Order matters. Add to the delayed set FIRST, then update Postgres.
		// If we crash in between, the job is still "running" with its
		// message unacknowledged, so it gets reclaimed (Phase 3). The
		// scheduler finds a delayed-set entry for a job that isn't
		// "retrying" and simply drops it. The opposite order could leave a
		// job "retrying" in Postgres with nothing that will ever re-queue it.
		if err := w.queue.ScheduleAt(ctx, j.ID, runAt); err != nil {
			return err
		}
		return w.repo.MarkRetrying(ctx, j.ID, j.Attempt, runErr.Error(), runAt)
	}

	log.Warn("job failed permanently; moving to dead-letter queue", "retryable", d.Retryable)
	if err := w.repo.MarkDead(ctx, j.ID, j.Attempt, runErr.Error()); err != nil {
		return err
	}
	// Postgres already says "dead", which is what GET /v1/dlq reads, so a
	// failure to write the DLQ stream is logged rather than treated as fatal.
	if err := w.queue.DeadLetter(ctx, j.ID, d.Reason); err != nil {
		log.Error("write to dead-letter stream failed", "error", err)
	}
	return nil
}

// run calls the job's provider with a per-call timeout.
func (w *Worker) run(ctx context.Context, j job.Job) (provider.CompletionResponse, error) {
	// These two failures can never fix themselves, so they are marked
	// Permanent: retrying would only waste attempts.
	p, ok := w.providers[j.Provider]
	if !ok {
		return provider.CompletionResponse{}, retry.Permanent(fmt.Errorf("no provider named %q", j.Provider))
	}

	var payload job.CompletionPayload
	if err := json.Unmarshal(j.Payload, &payload); err != nil {
		return provider.CompletionResponse{}, retry.Permanent(fmt.Errorf("decode payload: %w", err))
	}

	// The child context is cancelled after providerTimeout OR when ctx is
	// cancelled, whichever comes first. Contexts form a tree: cancelling a
	// parent cancels every child.
	callCtx, cancel := context.WithTimeout(ctx, w.providerTimeout)
	defer cancel()

	return p.Complete(callCtx, provider.CompletionRequest{
		// Unique per attempt, so a re-run after a crash is distinguishable.
		RequestID: fmt.Sprintf("%s:%d", j.ID, j.Attempt),
		Model:     payload.Model,
		Prompt:    payload.Prompt,
	})
}

func (w *Worker) ack(ctx context.Context, m queue.Message, log *slog.Logger) {
	if err := w.queue.Ack(ctx, m); err != nil {
		// Harmless for correctness: the job's state is already final, so a
		// redelivery will be skipped by MarkRunning's state check.
		log.Error("ack failed", "error", err)
	}
}

// sleep pauses for d, but returns early if ctx is cancelled.
func sleep(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
	case <-ctx.Done():
	}
}
