// Package scheduler runs Relay's background housekeeping. On every tick it:
//
//  1. Promotes due jobs: retries whose backoff has passed and jobs whose
//     run_at has arrived move from the delayed set back onto the streams.
//  2. Reclaims stuck jobs: messages a worker took but stopped heartbeating
//     (it crashed, was killed, or froze) are taken over and re-queued.
//  3. Sweeps lost jobs: jobs saved in Postgres that never made it into
//     Redis (the "dual write" gap) are put on a stream.
//  4. Trims the streams (every trimEvery), deleting entries that have been
//     delivered and acknowledged, and removes consumers left behind by
//     workers that no longer exist.
//
// Every step is idempotent (safe to repeat), so a crash at any point, or
// two schedulers running at once, can cause duplicate stream messages but
// never a lost job. Workers skip duplicates because the job is no longer
// "queued" by the time they see the second message.
package scheduler

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/hemampandey/relay/internal/job"
	"github.com/hemampandey/relay/internal/metrics"
	"github.com/hemampandey/relay/internal/queue"
)

const (
	// batchSize caps how many items one tick handles per step, so a huge
	// backlog is worked through in steady chunks instead of one enormous pass.
	batchSize = 500
	// trimEvery is how often the streams are trimmed and stale consumers
	// removed. Neither is urgent, so there is no need to do it every tick.
	trimEvery = 10 * time.Second
	// staleConsumerIdle: a consumer that hasn't even attempted a read for
	// this long belongs to a worker that is gone (live ones read every 2s).
	staleConsumerIdle = 5 * time.Minute
)

// Config lists everything New needs.
type Config struct {
	Repo     *job.Repository
	Queue    *queue.Queue
	Interval time.Duration // how often to run the three steps
	// VisibilityTimeout: a message un-heartbeated for this long is reclaimed.
	VisibilityTimeout time.Duration
	// SweepAfter: a job queued this long (or scheduled and overdue by this
	// much) is assumed to be missing from Redis and is enqueued again.
	SweepAfter time.Duration
	Metrics    *metrics.Metrics
	Logger     *slog.Logger
}

// Scheduler runs the housekeeping loop.
type Scheduler struct {
	cfg    Config
	logger *slog.Logger
}

// New returns a Scheduler.
func New(cfg Config) *Scheduler {
	return &Scheduler{cfg: cfg, logger: cfg.Logger.With("component", "scheduler")}
}

// Run does housekeeping every interval until ctx is cancelled.
func (s *Scheduler) Run(ctx context.Context) error {
	s.logger.Info("scheduler started",
		"interval", s.cfg.Interval.String(),
		"visibility_timeout", s.cfg.VisibilityTimeout.String(),
		"sweep_after", s.cfg.SweepAfter.String())

	// A Ticker delivers the current time on its channel C once per
	// interval. Stop releases it when we return.
	ticker := time.NewTicker(s.cfg.Interval)
	defer ticker.Stop()

	var lastTrim time.Time
	for {
		select {
		case <-ctx.Done():
			s.logger.Info("scheduler stopped")
			return nil
		case <-ticker.C:
			s.promoteDue(ctx)
			s.reclaim(ctx)
			s.sweep(ctx)
			if time.Since(lastTrim) >= trimEvery {
				s.tidy(ctx)
				lastTrim = time.Now()
			}
		}
	}
}

// ---- 1. Promote due jobs ----------------------------------------------------

func (s *Scheduler) promoteDue(ctx context.Context) {
	ids, err := s.cfg.Queue.Due(ctx, time.Now(), batchSize)
	if err != nil {
		s.logger.Error("read due jobs failed", "error", err)
		return
	}
	for _, id := range ids {
		s.promote(ctx, id)
	}
}

// promote moves one job from the delayed set onto its stream:
//
//  1. Postgres: scheduled/retrying -> queued.
//  2. XADD the job ID to its stream.
//  3. ZREM it from the delayed set, only after the XADD succeeded.
//
// If we crash after step 1, the next tick finds the job already "queued"
// and still in the set, so it simply does steps 2 and 3.
func (s *Scheduler) promote(ctx context.Context, id string) {
	log := s.logger.With("job_id", id)

	j, err := s.cfg.Repo.MarkQueued(ctx, id)
	if errors.Is(err, job.ErrNotClaimable) || errors.Is(err, job.ErrNotFound) {
		current, getErr := s.cfg.Repo.Get(ctx, id)
		switch {
		case errors.Is(getErr, job.ErrNotFound) || isFinal(current.State):
			// Gone, cancelled or finished: nothing to run. Drop the entry.
			log.Info("dropping delayed entry: job no longer waiting", "state", current.State)
			s.unschedule(ctx, id, log)
			return
		case getErr != nil || current.State != job.StateQueued:
			// Most likely "running": the worker added this entry and is
			// about to mark the job "retrying" (see worker.fail). Dropping
			// the entry now would strand the job, so leave it for the
			// next tick, by which time the state will have settled.
			return
		}
		j, err = current, nil // queued by an earlier, interrupted pass
	}
	if err != nil {
		log.Error("mark job queued failed", "error", err)
		return // stays in the delayed set; next tick tries again
	}

	if err := s.cfg.Queue.Enqueue(ctx, j.ID, j.Priority); err != nil {
		log.Error("enqueue failed", "error", err)
		return // stays in the delayed set; next tick tries again
	}
	s.unschedule(ctx, id, log)
	log.Info("job promoted", "priority", j.Priority)
}

// tidy trims the streams and removes stale consumers.
func (s *Scheduler) tidy(ctx context.Context) {
	if err := s.cfg.Queue.Trim(ctx); err != nil {
		s.logger.Error("trim streams failed", "error", err)
	}
	n, err := s.cfg.Queue.RemoveStaleConsumers(ctx, staleConsumerIdle)
	if err != nil {
		s.logger.Error("remove stale consumers failed", "error", err)
	}
	if n > 0 {
		s.logger.Info("removed stale consumers", "count", n)
	}
}

// isFinal reports whether a job has reached a state it can only leave by
// an explicit action (a DLQ retry), never by the scheduler.
func isFinal(st job.State) bool {
	return st == job.StateSucceeded || st == job.StateDead || st == job.StateCancelled
}

func (s *Scheduler) unschedule(ctx context.Context, id string, log *slog.Logger) {
	if err := s.cfg.Queue.Unschedule(ctx, id); err != nil {
		log.Error("remove from delayed set failed", "error", err)
	}
}

// ---- 2. Reclaim stuck jobs ---------------------------------------------------

func (s *Scheduler) reclaim(ctx context.Context) {
	msgs, err := s.cfg.Queue.Reclaim(ctx, s.cfg.VisibilityTimeout, batchSize)
	if err != nil {
		s.logger.Error("reclaim failed", "error", err)
		return
	}
	for _, m := range msgs {
		s.recover(ctx, m)
	}
}

// recover decides what to do with one reclaimed message. Postgres, not the
// message, says what happened, so we look the job up first:
//
//   - running:  its worker died mid-job. Re-queue it (or, if that was its
//     last attempt, dead-letter it so a job that kills workers can't loop
//     forever).
//   - queued:   its worker died before claiming it. Put it on the stream again.
//   - anything else: the outcome was saved but the worker died before its
//     XACK. Nothing to do except acknowledge.
//
// The old message is acknowledged only after the job is safely re-queued.
func (s *Scheduler) recover(ctx context.Context, m queue.Message) {
	log := s.logger.With("job_id", m.JobID, "message_id", m.ID)

	j, err := s.cfg.Repo.Get(ctx, m.JobID)
	if errors.Is(err, job.ErrNotFound) {
		s.ack(ctx, m, log)
		return
	}
	if err != nil {
		log.Error("load reclaimed job failed", "error", err)
		return // still pending; the next reclaim retries
	}

	switch j.State {
	case job.StateRunning:
		if j.Attempt >= j.MaxAttempts {
			const reason = "worker stopped responding during the final attempt"
			if err := s.cfg.Repo.MarkDead(ctx, j.ID, j.Attempt, reason); err != nil {
				log.Error("dead-letter reclaimed job failed", "error", err)
				return
			}
			if err := s.cfg.Queue.DeadLetter(ctx, j.ID, "worker_lost"); err != nil {
				log.Error("write to dead-letter stream failed", "error", err)
			}
			s.cfg.Metrics.JobsReclaimed.Inc()
			s.cfg.Metrics.JobsCompleted.WithLabelValues(string(job.StateDead)).Inc()
			log.Warn("reclaimed job dead-lettered: attempts exhausted", "attempt", j.Attempt)
			s.ack(ctx, m, log)
			return
		}
		if _, err := s.cfg.Repo.Requeue(ctx, j.ID, j.Attempt); err != nil {
			// ErrNotClaimable here means the worker finished just now;
			// the next reclaim pass will see the new state and act on it.
			log.Info("not re-queuing reclaimed job", "reason", err)
			return
		}
		s.cfg.Metrics.JobsReclaimed.Inc()
		log.Warn("worker lost; job re-queued", "attempt", j.Attempt)
		fallthrough // now queued, so continue exactly like the next case

	case job.StateQueued:
		if err := s.cfg.Queue.Enqueue(ctx, j.ID, j.Priority); err != nil {
			log.Error("re-enqueue reclaimed job failed", "error", err)
			return // still pending; the next reclaim retries
		}
		s.ack(ctx, m, log)

	default:
		// succeeded, dead, retrying, scheduled or cancelled: already handled.
		s.ack(ctx, m, log)
	}
}

func (s *Scheduler) ack(ctx context.Context, m queue.Message, log *slog.Logger) {
	if err := s.cfg.Queue.Ack(ctx, m); err != nil {
		log.Error("ack reclaimed message failed", "error", err)
	}
}

// ---- 3. Sweep lost jobs -------------------------------------------------------

// sweep closes the "dual write" gap: the API saves a job in Postgres and
// then adds it to Redis, and if it crashes (or Redis fails) in between, the
// job exists in Postgres but nothing in Redis will ever deliver it.
//
// We can't cheaply ask Redis "is this job on a stream?", so instead any job
// queued for longer than SweepAfter (or scheduled and overdue by that much)
// is enqueued again. If it WAS in Redis all along (just a long backlog),
// the extra message is harmless: whichever message a worker gets second is
// skipped. SweepAfter should therefore be well above the normal queue wait.
func (s *Scheduler) sweep(ctx context.Context) {
	jobs, err := s.cfg.Repo.SweepStale(ctx, s.cfg.SweepAfter, batchSize)
	if err != nil {
		s.logger.Error("sweep failed", "error", err)
		return
	}
	for _, j := range jobs {
		if err := s.cfg.Queue.Enqueue(ctx, j.ID, j.Priority); err != nil {
			// queued_at was already reset, so this job will be swept
			// again after another SweepAfter.
			s.logger.Error("re-enqueue swept job failed", "job_id", j.ID, "error", err)
			continue
		}
		s.logger.Warn("lost job re-enqueued by sweeper", "job_id", j.ID)
	}
}
