// Package worker takes job IDs off the queue and runs the jobs.
package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/hemampandey/relay/internal/cost"
	"github.com/hemampandey/relay/internal/job"
	"github.com/hemampandey/relay/internal/metrics"
	"github.com/hemampandey/relay/internal/provider"
	"github.com/hemampandey/relay/internal/queue"
	"github.com/hemampandey/relay/internal/ratelimit"
	"github.com/hemampandey/relay/internal/retry"
)

const (
	// readBlock is how long one XREADGROUP call waits for a message before
	// returning empty-handed. It also bounds how long a loop takes to
	// notice that it should stop.
	readBlock = 2 * time.Second

	// saveTimeout bounds how long saving a job's outcome may take. Saving
	// uses its own context (see handle), so it needs its own limit.
	saveTimeout = 5 * time.Second
)

// errLeaseLost is the "cause" attached when the heartbeat discovers that
// another process has taken over this job's message.
var errLeaseLost = errors.New("lost ownership of the message")

// Worker runs jobs from the queue.
type Worker struct {
	name            string
	concurrency     int
	providerTimeout time.Duration
	heartbeatEvery  time.Duration
	shutdownTimeout time.Duration
	retry           retry.Policy
	limiter         *ratelimit.Limiter
	tokenReserve    int
	prices          cost.Table
	metrics         *metrics.Metrics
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
	// VisibilityTimeout is how long a message may go without a heartbeat
	// before the scheduler assumes this worker is dead and reclaims it.
	// The worker heartbeats four times per timeout, so a couple of slow
	// heartbeats in a row don't cause a false alarm.
	VisibilityTimeout time.Duration
	// ShutdownTimeout is how long in-flight jobs get to finish after a
	// shutdown signal before they are abandoned (and later reclaimed).
	ShutdownTimeout time.Duration
	Retry           retry.Policy // backoff between attempts
	// Limiter, if set, keeps calls under each provider's rate limits.
	Limiter *ratelimit.Limiter
	// OutputTokenReserve is the number of output tokens booked with the
	// limiter per call, on top of the prompt's estimated tokens.
	OutputTokenReserve int
	// Prices turns each successful call's token counts into cost_usd.
	Prices    cost.Table
	Metrics   *metrics.Metrics
	Repo      *job.Repository
	Queue     *queue.Queue
	Providers []provider.Provider
	Logger    *slog.Logger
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
		heartbeatEvery:  cfg.VisibilityTimeout / 4,
		shutdownTimeout: cfg.ShutdownTimeout,
		retry:           cfg.Retry,
		limiter:         cfg.Limiter,
		tokenReserve:    cfg.OutputTokenReserve,
		prices:          cfg.Prices,
		metrics:         cfg.Metrics,
		repo:            cfg.Repo,
		queue:           cfg.Queue,
		providers:       providers,
		logger:          cfg.Logger.With("worker", cfg.Name),
	}
}

// Run processes jobs until ctx is cancelled, then shuts down gracefully:
//
//  1. Stop reading new messages immediately.
//  2. Let jobs already running finish, for up to ShutdownTimeout.
//  3. If time runs out, cancel them. Their messages stay unacknowledged,
//     so the scheduler reclaims them and another worker runs them.
//
// It starts `concurrency` goroutines. A goroutine is a function running
// concurrently with the rest of the program; it costs a few KB of memory,
// so thousands are fine. Each goroutine runs its own read-process loop.
func (w *Worker) Run(ctx context.Context) error {
	if err := w.queue.EnsureGroup(ctx); err != nil {
		return err
	}
	w.logger.Info("worker started", "concurrency", w.concurrency, "heartbeat_every", w.heartbeatEvery.String())

	// Two contexts with different lifetimes:
	//   - ctx ("stop reading") is cancelled the moment a signal arrives.
	//   - jobCtx ("stop working") is cancelled only if the deadline passes.
	// context.WithoutCancel(ctx) makes a context that keeps ctx's values
	// but is NOT cancelled when ctx is, so jobs outlive the signal.
	jobCtx, cancelJobs := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelJobs()

	// A WaitGroup counts running goroutines. wg.Go starts a goroutine and
	// adds it to the count; wg.Wait blocks until every one has returned.
	var wg sync.WaitGroup
	for range w.concurrency {
		wg.Go(func() { w.loop(ctx, jobCtx) })
	}

	<-ctx.Done() // receiving from Done() blocks until the signal arrives
	w.logger.Info("shutting down: finishing in-flight jobs", "deadline", w.shutdownTimeout.String())

	// wg.Wait has no timeout of its own, so run it in a goroutine that
	// closes `finished` when it returns. Closing a channel wakes up every
	// receiver, which lets the select below race it against a timer.
	finished := make(chan struct{})
	go func() {
		wg.Wait()
		close(finished)
	}()

	select {
	case <-finished:
		w.logger.Info("worker stopped cleanly")
	case <-time.After(w.shutdownTimeout):
		w.logger.Warn("shutdown deadline reached; abandoning in-flight jobs for reclaiming")
		cancelJobs()
		<-finished
	}
	return nil
}

// loop reads messages until stopCtx is cancelled, running each job with
// jobCtx.
func (w *Worker) loop(stopCtx, jobCtx context.Context) {
	for stopCtx.Err() == nil {
		msgs, err := w.queue.Read(stopCtx, w.name, 1, readBlock)
		if err != nil {
			if stopCtx.Err() != nil {
				return
			}
			w.logger.Error("read from queue failed", "error", err)
			sleep(stopCtx, time.Second) // don't spin if Redis is down
			continue
		}
		// Even if a stop signal arrived during the read, these messages are
		// already ours, so handle them rather than leave them to be reclaimed.
		for _, m := range msgs {
			w.handle(jobCtx, m)
		}
	}
}

// handle runs one job and acknowledges its message.
//
// Delivery is at-least-once: the message is acknowledged only AFTER the
// job's final state is saved. If this process crashes anywhere before the
// XACK, the message stays pending in Redis and the scheduler reclaims it
// for another worker, so the job may run twice but is never lost.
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
		// is reclaimed later rather than lost.
		log.Error("claim job failed", "error", err)
		return
	}
	log = log.With("attempt", j.Attempt)
	log.Info("job started")

	// runCtx is cancelled when the job is done, or early if the heartbeat
	// finds we've lost the message. WithCancelCause lets the canceller
	// record WHY, which we read back below with context.Cause.
	runCtx, cancelRun := context.WithCancelCause(ctx)
	heartbeatDone := make(chan struct{})
	go func() {
		defer close(heartbeatDone)
		w.heartbeat(runCtx, cancelRun, m, log)
	}()

	resp, costUSD, runErr := w.run(runCtx, j, log)

	cancelRun(nil)  // stop the heartbeat...
	<-heartbeatDone // ...and wait until it has really stopped

	if runErr != nil {
		if errors.Is(context.Cause(runCtx), errLeaseLost) {
			// Someone else owns this job now. Don't record anything; the
			// message isn't ours to acknowledge either.
			log.Warn("abandoning job: message was reclaimed by another process")
			return
		}
		if ctx.Err() != nil {
			// The shutdown deadline cut the call short. That's not the
			// job's fault, so record nothing and leave the message
			// unacknowledged for reclaiming.
			log.Warn("shutdown interrupted job; leaving it for reclaiming")
			return
		}
	}

	// Save the outcome with a context that ignores shutdown: a result we
	// already paid for must not be thrown away just because the deadline
	// passed a moment later. It gets its own short timeout instead.
	saveCtx, cancelSave := context.WithTimeout(context.WithoutCancel(ctx), saveTimeout)
	defer cancelSave()

	if runErr == nil {
		result, _ := json.Marshal(job.CompletionResult{Text: resp.Text})
		err = w.repo.MarkSucceeded(saveCtx, j.ID, j.Attempt, result, resp.TokensIn, resp.TokensOut, costUSD)
	} else {
		err = w.fail(saveCtx, j, runErr, log)
	}

	switch {
	case errors.Is(err, job.ErrStaleAttempt):
		// A newer attempt owns this job now (it was reclaimed while we
		// worked); our result was rightly discarded.
		log.Warn("result discarded: attempt is stale")
	case err != nil:
		// Couldn't save the outcome. Don't ACK: leaving the message pending
		// is what keeps the job from being lost.
		log.Error("save job outcome failed", "error", err)
		return
	case runErr == nil:
		w.completed(j, job.StateSucceeded)
		log.Info("job succeeded", "tokens_in", resp.TokensIn, "tokens_out", resp.TokensOut, "cost_usd", costUSD)
	}
	w.ack(saveCtx, m, log)
}

// heartbeat resets the message's idle time every heartbeatEvery until ctx
// is cancelled. If it finds the message is no longer ours, it cancels the
// job with errLeaseLost so we stop spending tokens on it.
func (w *Worker) heartbeat(ctx context.Context, cancel context.CancelCauseFunc, m queue.Message, log *slog.Logger) {
	ticker := time.NewTicker(w.heartbeatEvery)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			owned, err := w.queue.Heartbeat(ctx, w.name, m)
			if err != nil {
				// One failed heartbeat isn't fatal: there are four per
				// visibility timeout. Keep working and try again.
				if ctx.Err() == nil {
					log.Warn("heartbeat failed", "error", err)
				}
				continue
			}
			if !owned {
				cancel(errLeaseLost)
				return
			}
		}
	}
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
		// message unacknowledged, so it gets reclaimed; the leftover entry
		// is harmless (at worst a duplicate message, which is skipped).
		// The opposite order could leave a job "retrying" in Postgres with
		// nothing that will ever re-queue it.
		//
		// The scheduler may see the new entry before MarkRetrying below has
		// run, while the job still says "running". It therefore never drops
		// an entry for a running job (see scheduler.promote).
		if err := w.queue.ScheduleAt(ctx, j.ID, runAt); err != nil {
			return err
		}
		if err := w.repo.MarkRetrying(ctx, j.ID, j.Attempt, runErr.Error(), runAt); err != nil {
			return err
		}
		w.metrics.JobRetries.WithLabelValues(j.Provider, d.Reason).Inc()
		return nil
	}

	log.Warn("job failed permanently; moving to dead-letter queue", "retryable", d.Retryable)
	if err := w.repo.MarkDead(ctx, j.ID, j.Attempt, runErr.Error()); err != nil {
		return err
	}
	w.completed(j, job.StateDead)
	// Postgres already says "dead", which is what GET /v1/dlq reads, so a
	// failure to write the DLQ stream is logged rather than treated as fatal.
	if err := w.queue.DeadLetter(ctx, j.ID, d.Reason); err != nil {
		log.Error("write to dead-letter stream failed", "error", err)
	}
	return nil
}

// run calls the job's provider: wait for rate-limit capacity, make the call
// with a timeout, report the outcome to the adaptive limiter, and price it.
func (w *Worker) run(ctx context.Context, j job.Job, log *slog.Logger) (provider.CompletionResponse, float64, error) {
	// These two failures can never fix themselves, so they are marked
	// Permanent: retrying would only waste attempts.
	p, ok := w.providers[j.Provider]
	if !ok {
		return provider.CompletionResponse{}, 0, retry.Permanent(fmt.Errorf("no provider named %q", j.Provider))
	}

	var payload job.CompletionPayload
	if err := json.Unmarshal(j.Payload, &payload); err != nil {
		return provider.CompletionResponse{}, 0, retry.Permanent(fmt.Errorf("decode payload: %w", err))
	}

	if w.limiter != nil {
		// Book the prompt's estimated tokens plus a reserve for the reply.
		// We wait for capacity rather than call anyway or drop the job.
		need := estimateTokens(payload.Prompt) + w.tokenReserve
		waited, err := w.limiter.Wait(ctx, p.Name(), need)
		w.metrics.RateLimitWait.WithLabelValues(p.Name()).Observe(waited.Seconds())
		if err != nil {
			return provider.CompletionResponse{}, 0, err
		}
		if waited > 100*time.Millisecond {
			log.Info("waited for rate limit", "provider", p.Name(), "waited", waited.String())
		}
	}

	// The child context is cancelled after providerTimeout OR when ctx is
	// cancelled, whichever comes first. Contexts form a tree: cancelling a
	// parent cancels every child. The timeout starts only after the rate
	// limit wait, so waiting in line doesn't eat into the call's time.
	callCtx, cancel := context.WithTimeout(ctx, w.providerTimeout)
	defer cancel()

	callStart := time.Now()
	resp, err := p.Complete(callCtx, provider.CompletionRequest{
		// Unique per attempt, so a re-run after a crash is distinguishable.
		RequestID: fmt.Sprintf("%s:%d", j.ID, j.Attempt),
		Model:     payload.Model,
		Prompt:    payload.Prompt,
	})
	w.metrics.JobDuration.WithLabelValues(p.Name()).Observe(time.Since(callStart).Seconds())
	w.adapt(ctx, p.Name(), err, log)
	if err != nil {
		return provider.CompletionResponse{}, 0, err
	}

	costUSD, priced := w.prices.Calculate(payload.Model, resp.TokensIn, resp.TokensOut)
	// Counted here, as soon as the call succeeds: the provider charges for
	// it even if saving the result later turns out to be stale.
	w.metrics.CostUSD.WithLabelValues(p.Name(), payload.Model).Add(costUSD)
	// TODO(me): if `priced` is false, the model is missing from the price
	// table and this job's cost is silently recorded as $0. Log a warning
	// (log.Warn) naming the model, so an operator notices and adds a price
	// with RELAY_PRICES. Then delete the `_ = priced` line below.
	_ = priced
	return resp, costUSD, nil
}

// adapt feeds a call's outcome back to the adaptive limiter (AIMD): a 429
// halves the provider's rate, a success nudges it back up.
func (w *Worker) adapt(ctx context.Context, providerName string, callErr error, log *slog.Logger) {
	var se *provider.StatusError
	is429 := errors.As(callErr, &se) && se.StatusCode == http.StatusTooManyRequests
	if is429 {
		w.metrics.Provider429.WithLabelValues(providerName).Inc()
	}
	// Other errors (500s, timeouts) say nothing about rate limits.
	if w.limiter == nil || (callErr != nil && !is429) {
		return
	}

	var factor float64
	var err error
	if is429 {
		factor, err = w.limiter.OnRateLimited(ctx, providerName)
	} else {
		factor, err = w.limiter.OnSuccess(ctx, providerName)
	}
	if err != nil {
		log.Warn("rate limit feedback failed", "error", err)
		return
	}
	w.metrics.RateLimitFactor.WithLabelValues(providerName).Set(factor)
	if is429 {
		log.Warn("provider returned 429; slowing down", "provider", providerName, "rate_factor", factor)
	}
}

// completed records a job reaching a final state.
func (w *Worker) completed(j job.Job, final job.State) {
	w.metrics.JobsCompleted.WithLabelValues(string(final)).Inc()
	// created_at comes from Postgres's clock and time.Now from ours; the
	// small skew between them doesn't matter for a seconds-scale metric.
	w.metrics.JobEndToEnd.Observe(time.Since(j.CreatedAt).Seconds())
}

// estimateTokens uses the rule of thumb that one token is about four
// characters of English text, rounding up.
func estimateTokens(s string) int {
	return (len(s) + 3) / 4
}

func (w *Worker) ack(ctx context.Context, m queue.Message, log *slog.Logger) {
	if err := w.queue.Ack(ctx, m); err != nil {
		// Harmless for correctness: the job's state is already final, so
		// the reclaimer will find it finished and just acknowledge it.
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
