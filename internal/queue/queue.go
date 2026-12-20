// Package queue moves job IDs from the API to workers using Redis Streams.
//
// A stream is an append-only log. A consumer group lets several workers
// share one stream: Redis hands each message to exactly one consumer in the
// group and remembers it as "pending" until that consumer acknowledges it
// (XACK). A message that is never acknowledged is not lost; Phase 3 uses
// XAUTOCLAIM to give such messages to another worker.
//
// Messages carry only the job ID. Postgres holds everything else.
//
// The package also manages the delayed set (jobs waiting for a retry or a
// run_at time) and the dead-letter stream.
package queue

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/hemampandey/relay/internal/job"
	"github.com/hemampandey/relay/internal/metrics"
)

// GroupName is the consumer group every worker joins.
const GroupName = "workers"

const (
	// DelayedKey is a sorted set of job IDs waiting for their run_at time.
	// A sorted set keeps members ordered by a numeric score; the score here
	// is the due time in Unix milliseconds, so "everything due by now" is
	// one range query.
	DelayedKey = "relay:delayed"

	// DLQStream records every job that was dead-lettered. Postgres stays the
	// source of truth (GET /v1/dlq reads from Postgres); the stream gives
	// operators and tools a live feed of failures to watch or consume.
	DLQStream = "relay:dlq"

	// dlqMaxLen bounds the DLQ stream so it can't grow forever. Old entries
	// are trimmed; the jobs themselves remain in Postgres.
	dlqMaxLen = 10_000
)

// streams lists every job stream, high priority first.
var streams = []string{StreamName(job.PriorityHigh), StreamName(job.PriorityNormal)}

// StreamName returns the Redis stream key for a priority,
// e.g. "relay:jobs:normal".
func StreamName(p job.Priority) string {
	return "relay:jobs:" + string(p)
}

// Message is one delivery of a job ID to a worker.
type Message struct {
	Stream string // which stream it came from (needed to ACK it)
	ID     string // Redis's message ID, e.g. "1733822400000-0"
	JobID  string
}

// Queue wraps a Redis client with Relay's stream operations.
type Queue struct {
	rdb *redis.Client
}

// New returns a Queue that uses the given Redis client.
func New(rdb *redis.Client) *Queue {
	return &Queue{rdb: rdb}
}

// Enqueue appends a job ID to the stream for its priority (XADD).
func (q *Queue) Enqueue(ctx context.Context, jobID string, p job.Priority) error {
	err := q.rdb.XAdd(ctx, &redis.XAddArgs{
		Stream: StreamName(p),
		Values: map[string]any{"job_id": jobID},
	}).Err()
	if err != nil {
		return fmt.Errorf("enqueue job %s: %w", jobID, err)
	}
	return nil
}

// EnsureGroup creates the consumer group on every stream, creating the
// streams too if needed (MKSTREAM). It is safe to call on every start-up.
func (q *Queue) EnsureGroup(ctx context.Context) error {
	for _, s := range streams {
		// "0" means a brand-new group starts from the beginning of the
		// stream, so jobs enqueued before any worker started are not skipped.
		err := q.rdb.XGroupCreateMkStream(ctx, s, GroupName, "0").Err()
		// BUSYGROUP means the group already exists, which is what we want.
		if err != nil && !strings.HasPrefix(err.Error(), "BUSYGROUP") {
			return fmt.Errorf("create group on %s: %w", s, err)
		}
	}
	return nil
}

// Read returns up to `count` new messages for this consumer, high priority
// first. It waits up to `block` if there are none, and returns an empty
// slice (not an error) if nothing arrived in time.
//
// Priority is strict: "high" is checked on its own first, without waiting.
// Only if it is empty does the consumer wait on both streams together, so a
// high-priority job that arrives during the wait is still picked up at once.
func (q *Queue) Read(ctx context.Context, consumer string, count int64, block time.Duration) ([]Message, error) {
	// Block: -1 means "don't wait at all". Careful: in go-redis, Block: 0
	// would send BLOCK 0, which in Redis means "wait forever".
	msgs, err := q.read(ctx, consumer, count, -1, StreamName(job.PriorityHigh))
	if err != nil || len(msgs) > 0 {
		return msgs, err
	}
	return q.read(ctx, consumer, count, block, streams...)
}

// read runs one XREADGROUP over the given streams.
func (q *Queue) read(ctx context.Context, consumer string, count int64, block time.Duration, names ...string) ([]Message, error) {
	// XREADGROUP takes all stream names followed by one ID per stream.
	// ">" means "messages never delivered to anyone in this group".
	args := make([]string, 0, 2*len(names))
	args = append(args, names...)
	for range names {
		args = append(args, ">")
	}

	res, err := q.rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group:    GroupName,
		Consumer: consumer,
		Streams:  args,
		Count:    count,
		Block:    block,
	}).Result()
	if errors.Is(err, redis.Nil) {
		return nil, nil // nothing available
	}
	if err != nil {
		return nil, fmt.Errorf("read from streams: %w", err)
	}

	// Redis returns streams in the order we listed them, and we always list
	// high before normal, so high-priority messages come first here too.
	var msgs []Message
	for _, stream := range res {
		for _, m := range stream.Messages {
			// A type assertion: Values is map[string]any, so we must check
			// the value really is a string before using it as one.
			jobID, _ := m.Values["job_id"].(string)
			msgs = append(msgs, Message{Stream: stream.Stream, ID: m.ID, JobID: jobID})
		}
	}
	return msgs, nil
}

// Ack tells Redis the message is fully handled (XACK), removing it from the
// group's pending list. Call it only after the job's final state is saved.
func (q *Queue) Ack(ctx context.Context, m Message) error {
	if err := q.rdb.XAck(ctx, m.Stream, GroupName, m.ID).Err(); err != nil {
		return fmt.Errorf("ack message %s: %w", m.ID, err)
	}
	return nil
}

// reclaimConsumer is the consumer name that reclaimed messages are moved to
// while the scheduler decides what to do with them.
const reclaimConsumer = "reclaimer"

// Reclaim takes over messages that a consumer received but has not
// acknowledged for at least minIdle (XAUTOCLAIM). Those belong to workers
// that crashed, were killed, or froze. It returns at most `count` messages
// per stream.
//
// "Idle" is the time since the message was last delivered or claimed.
// Heartbeat resets it, so a healthy worker's long-running job is never
// reclaimed, however long it takes.
func (q *Queue) Reclaim(ctx context.Context, minIdle time.Duration, count int64) ([]Message, error) {
	var msgs []Message
	for _, s := range streams {
		// "0-0" starts from the oldest pending message, which is the most
		// likely to be idle. The returned cursor is ignored: anything not
		// reached this time is picked up on the next call.
		res, _, err := q.rdb.XAutoClaim(ctx, &redis.XAutoClaimArgs{
			Stream:   s,
			Group:    GroupName,
			Consumer: reclaimConsumer,
			MinIdle:  minIdle,
			Start:    "0-0",
			Count:    count,
		}).Result()
		if err != nil {
			return nil, fmt.Errorf("reclaim from %s: %w", s, err)
		}
		for _, m := range res {
			jobID, _ := m.Values["job_id"].(string)
			msgs = append(msgs, Message{Stream: s, ID: m.ID, JobID: jobID})
		}
	}
	return msgs, nil
}

// Heartbeat tells Redis this consumer is still working on m, by resetting
// the message's idle time to zero (XCLAIM ... JUSTID to ourselves).
//
// It returns false if the message is no longer pending, which means it was
// already acknowledged elsewhere: the job was reclaimed and handled, and
// the caller should stop working on it.
func (q *Queue) Heartbeat(ctx context.Context, consumer string, m Message) (bool, error) {
	ids, err := q.rdb.XClaimJustID(ctx, &redis.XClaimArgs{
		Stream:   m.Stream,
		Group:    GroupName,
		Consumer: consumer,
		MinIdle:  0,
		Messages: []string{m.ID},
	}).Result()
	if err != nil {
		return false, fmt.Errorf("heartbeat %s: %w", m.ID, err)
	}
	return len(ids) == 1, nil
}

// ScheduleAt adds a job to the delayed set, due at the given time (ZADD).
// Adding the same job again just updates its due time.
func (q *Queue) ScheduleAt(ctx context.Context, jobID string, at time.Time) error {
	err := q.rdb.ZAdd(ctx, DelayedKey, redis.Z{Score: float64(at.UnixMilli()), Member: jobID}).Err()
	if err != nil {
		return fmt.Errorf("schedule job %s: %w", jobID, err)
	}
	return nil
}

// Due returns up to `limit` job IDs whose due time is at or before now
// (ZRANGE ... BYSCORE). It does not remove them; call Unschedule once each
// one has been safely re-queued.
func (q *Queue) Due(ctx context.Context, now time.Time, limit int64) ([]string, error) {
	ids, err := q.rdb.ZRangeArgs(ctx, redis.ZRangeArgs{
		Key:     DelayedKey,
		Start:   "-inf",
		Stop:    strconv.FormatInt(now.UnixMilli(), 10),
		ByScore: true,
		Count:   limit,
	}).Result()
	if err != nil {
		return nil, fmt.Errorf("read due jobs: %w", err)
	}
	return ids, nil
}

// Unschedule removes a job from the delayed set (ZREM).
func (q *Queue) Unschedule(ctx context.Context, jobID string) error {
	if err := q.rdb.ZRem(ctx, DelayedKey, jobID).Err(); err != nil {
		return fmt.Errorf("unschedule job %s: %w", jobID, err)
	}
	return nil
}

// DeadLetter appends a dead job to the DLQ stream (XADD with MAXLEN).
func (q *Queue) DeadLetter(ctx context.Context, jobID, reason string) error {
	err := q.rdb.XAdd(ctx, &redis.XAddArgs{
		Stream: DLQStream,
		MaxLen: dlqMaxLen,
		Approx: true, // "~" trimming: much cheaper, may keep a few extra
		Values: map[string]any{"job_id": jobID, "reason": reason},
	}).Err()
	if err != nil {
		return fmt.Errorf("dead-letter job %s: %w", jobID, err)
	}
	return nil
}

// Stats measures the queue for the relay_queue_depth metrics.
//
// XINFO GROUPS reports, per stream and consumer group, "lag" (entries not
// yet delivered to any consumer: the jobs waiting) and "pending" (entries
// delivered but not yet acknowledged: the jobs in flight). XLEN would be
// wrong here, because acknowledged messages stay in the stream.
func (q *Queue) Stats(ctx context.Context) (metrics.QueueStats, error) {
	s := metrics.QueueStats{Waiting: map[string]int64{}, InFlight: map[string]int64{}}
	for _, p := range []job.Priority{job.PriorityHigh, job.PriorityNormal} {
		groups, err := q.rdb.XInfoGroups(ctx, StreamName(p)).Result()
		if err != nil {
			return metrics.QueueStats{}, fmt.Errorf("xinfo groups %s: %w", p, err)
		}
		for _, g := range groups {
			if g.Name == GroupName {
				s.Waiting[string(p)] = g.Lag
				s.InFlight[string(p)] = g.Pending
			}
		}
	}
	delayed, err := q.rdb.ZCard(ctx, DelayedKey).Result()
	if err != nil {
		return metrics.QueueStats{}, fmt.Errorf("zcard delayed: %w", err)
	}
	s.Delayed = delayed
	return s, nil
}

// Trim deletes stream entries that are no longer needed, so Redis memory
// doesn't grow forever. XACK alone does not delete anything: an
// acknowledged message stays in the stream.
//
// An entry can go once it has been delivered AND acknowledged. Delivered
// means its ID is at or below the group's last-delivered-id; acknowledged
// means it is not pending. So everything older than the oldest pending
// entry (or, with nothing pending, the last-delivered entry) is safe to
// remove: XTRIM MINID removes exactly the entries with smaller IDs.
//
// New deliveries only ever have higher IDs, so a message delivered while
// this runs can never be trimmed by mistake.
func (q *Queue) Trim(ctx context.Context) error {
	for _, s := range streams {
		groups, err := q.rdb.XInfoGroups(ctx, s).Result()
		if err != nil {
			return fmt.Errorf("xinfo groups %s: %w", s, err)
		}
		minID := ""
		for _, g := range groups {
			if g.Name == GroupName {
				minID = g.LastDeliveredID
			}
		}
		if minID == "" || minID == "0-0" {
			continue // nothing delivered yet
		}

		pending, err := q.rdb.XPending(ctx, s, GroupName).Result()
		if err != nil {
			return fmt.Errorf("xpending %s: %w", s, err)
		}
		if pending.Count > 0 {
			minID = pending.Lower // oldest message still being worked on
		}

		// Exact trimming: its cost grows with the number of entries
		// removed, which is fine every few seconds. (Approximate "~"
		// trimming is cheaper but only removes whole blocks of entries.)
		if err := q.rdb.XTrimMinID(ctx, s, minID).Err(); err != nil {
			return fmt.Errorf("xtrim %s: %w", s, err)
		}
	}
	return nil
}

// RemoveStaleConsumers deletes consumers left behind by workers that no
// longer exist. Every worker process registers a consumer the first time it
// reads, and Redis keeps it forever, so a deployment that replaces workers
// (or the chaos test, which kills one every 10s) piles them up.
//
// A consumer is deleted only if BOTH hold:
//   - pending == 0: XGROUP DELCONSUMER also discards the consumer's pending
//     messages, which would lose them. With none pending, nothing is lost.
//   - idle >= minIdle: "idle" is the time since the consumer's last
//     ATTEMPTED read. A live worker attempts a read at least every few
//     seconds (even with an empty queue), so a long idle time means the
//     process is gone, and it can't be reading at the moment we delete.
//
// Deleting a live consumer by mistake would be harmless anyway: Redis
// recreates a consumer automatically on its next XREADGROUP.
func (q *Queue) RemoveStaleConsumers(ctx context.Context, minIdle time.Duration) (int, error) {
	removed := 0
	for _, s := range streams {
		consumers, err := q.rdb.XInfoConsumers(ctx, s, GroupName).Result()
		if err != nil {
			return removed, fmt.Errorf("xinfo consumers %s: %w", s, err)
		}
		for _, c := range consumers {
			if c.Pending > 0 || c.Idle < minIdle || c.Name == reclaimConsumer {
				continue
			}
			if err := q.rdb.XGroupDelConsumer(ctx, s, GroupName, c.Name).Err(); err != nil {
				return removed, fmt.Errorf("delete consumer %s on %s: %w", c.Name, s, err)
			}
			removed++
		}
	}
	return removed, nil
}

// Ping checks that Redis is reachable (used by /readyz).
func (q *Queue) Ping(ctx context.Context) error {
	return q.rdb.Ping(ctx).Err()
}
