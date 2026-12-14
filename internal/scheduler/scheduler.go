// Package scheduler moves jobs whose time has come from the delayed set
// back onto the job streams. It handles both retries waiting out their
// backoff and jobs submitted with a future run_at.
package scheduler

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/hemampandey/relay/internal/job"
	"github.com/hemampandey/relay/internal/queue"
)

// batchSize caps how many due jobs one tick handles, so a huge backlog is
// worked through in steady chunks instead of one enormous pass.
const batchSize = 500

// Scheduler periodically promotes due jobs.
type Scheduler struct {
	repo     *job.Repository
	queue    *queue.Queue
	interval time.Duration
	logger   *slog.Logger
}

// New returns a Scheduler that checks for due jobs every interval.
func New(repo *job.Repository, q *queue.Queue, interval time.Duration, logger *slog.Logger) *Scheduler {
	return &Scheduler{repo: repo, queue: q, interval: interval, logger: logger.With("component", "scheduler")}
}

// Run promotes due jobs every interval until ctx is cancelled.
func (s *Scheduler) Run(ctx context.Context) error {
	s.logger.Info("scheduler started", "interval", s.interval.String())

	// A Ticker delivers the current time on its channel C once per
	// interval. Stop releases it when we return.
	ticker := time.NewTicker(s.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			s.logger.Info("scheduler stopped")
			return nil
		case <-ticker.C:
			s.promoteDue(ctx)
		}
	}
}

// promoteDue handles one batch of due jobs.
func (s *Scheduler) promoteDue(ctx context.Context) {
	ids, err := s.queue.Due(ctx, time.Now(), batchSize)
	if err != nil {
		s.logger.Error("read due jobs failed", "error", err)
		return
	}
	for _, id := range ids {
		s.promote(ctx, id)
	}
}

// promote moves one job from the delayed set onto its stream.
//
// Every step is safe to repeat, so a crash at any point (or two schedulers
// running at once) never loses a job:
//
//  1. Postgres: scheduled/retrying -> queued.
//  2. XADD the job ID to its stream.
//  3. ZREM it from the delayed set, only after the XADD succeeded.
//
// If we crash after step 1, the next tick finds the job already "queued"
// and still in the set, so it simply does steps 2 and 3. At worst that
// means a duplicate stream message, which a worker skips because the job
// is no longer "queued" by then.
func (s *Scheduler) promote(ctx context.Context, id string) {
	log := s.logger.With("job_id", id)

	j, err := s.repo.MarkQueued(ctx, id)
	if errors.Is(err, job.ErrNotClaimable) || errors.Is(err, job.ErrNotFound) {
		current, getErr := s.repo.Get(ctx, id)
		if getErr != nil || current.State != job.StateQueued {
			// Cancelled, finished or gone: nothing to run. Drop the entry.
			log.Info("dropping delayed entry: job no longer waiting", "state", current.State)
			s.unschedule(ctx, id, log)
			return
		}
		j, err = current, nil // queued by an earlier, interrupted pass
	}
	if err != nil {
		log.Error("mark job queued failed", "error", err)
		return // stays in the delayed set; next tick tries again
	}

	if err := s.queue.Enqueue(ctx, j.ID, j.Priority); err != nil {
		log.Error("enqueue failed", "error", err)
		return // stays in the delayed set; next tick tries again
	}
	s.unschedule(ctx, id, log)
	log.Info("job promoted", "priority", j.Priority)
}

func (s *Scheduler) unschedule(ctx context.Context, id string, log *slog.Logger) {
	if err := s.queue.Unschedule(ctx, id); err != nil {
		log.Error("remove from delayed set failed", "error", err)
	}
}
