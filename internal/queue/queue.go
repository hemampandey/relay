// Package queue moves job IDs from the API to workers using Redis Streams.
//
// A stream is an append-only log. A consumer group lets several workers
// share one stream: Redis hands each message to exactly one consumer in the
// group and remembers it as "pending" until that consumer acknowledges it
// (XACK). A message that is never acknowledged is not lost; Phase 3 uses
// XAUTOCLAIM to give such messages to another worker.
//
// Messages carry only the job ID. Postgres holds everything else.
package queue

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/hemampandey/relay/internal/job"
)

// GroupName is the consumer group every worker joins.
const GroupName = "workers"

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

// Read waits up to `block` for new messages for this consumer (XREADGROUP).
// It returns an empty slice, not an error, when nothing arrived in time.
//
// Phase 1 reads both streams in one call, so priority is not strictly
// enforced yet. Phase 4 makes workers always drain "high" first.
func (q *Queue) Read(ctx context.Context, consumer string, count int64, block time.Duration) ([]Message, error) {
	// XREADGROUP takes all stream names followed by one ID per stream.
	// ">" means "messages never delivered to anyone in this group".
	args := make([]string, 0, 2*len(streams))
	args = append(args, streams...)
	for range streams {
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
		return nil, nil // timed out with no messages
	}
	if err != nil {
		return nil, fmt.Errorf("read from streams: %w", err)
	}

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

// Ping checks that Redis is reachable (used by /readyz).
func (q *Queue) Ping(ctx context.Context) error {
	return q.rdb.Ping(ctx).Err()
}
