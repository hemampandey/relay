// Package job defines the Job model and stores jobs in PostgreSQL.
//
// Postgres is Relay's source of truth: the Redis queue only carries job IDs,
// and every fact about a job (state, attempts, result, cost) lives here.
package job

import (
	"encoding/json"
	"time"
)

// State is where a job is in its lifecycle. Go has no enum keyword; a named
// string type plus constants is the idiomatic substitute, and it stops you
// from passing an arbitrary string where a State is expected.
type State string

// The full lifecycle. See state.go for which moves between them are allowed.
const (
	StateScheduled State = "scheduled"
	StateQueued    State = "queued"
	StateRunning   State = "running"
	StateRetrying  State = "retrying"
	StateSucceeded State = "succeeded"
	StateDead      State = "dead"
	StateCancelled State = "cancelled"
)

// Priority picks which Redis stream a job goes into.
type Priority string

// Supported priorities.
const (
	PriorityHigh   Priority = "high"
	PriorityNormal Priority = "normal"
)

// TypeLLMCompletion is the only job type so far.
const TypeLLMCompletion = "llm.completion"

// Job is one row of the jobs table.
//
// Pointer fields (*time.Time, *string) are nullable columns: nil means NULL.
// json.RawMessage holds JSON bytes as-is, without decoding them.
type Job struct {
	ID          string
	APIKeyID    string
	Type        string
	Provider    string
	Payload     json.RawMessage
	Priority    Priority
	State       State
	Attempt     int
	MaxAttempts int
	Result      json.RawMessage
	LastError   *string
	TokensIn    int
	TokensOut   int
	CostUSD     float64
	RunAt       *time.Time
	CreatedAt   time.Time
	StartedAt   *time.Time
	FinishedAt  *time.Time
}

// CompletionPayload is the payload of an llm.completion job.
type CompletionPayload struct {
	Model  string `json:"model"`
	Prompt string `json:"prompt"`
}

// CompletionResult is what a worker stores in Job.Result on success.
type CompletionResult struct {
	Text string `json:"text"`
}

// NewJob holds the fields set when a job is submitted. Everything else
// (ID, attempt, timestamps) is set by the database.
type NewJob struct {
	APIKeyID    string
	Type        string
	Provider    string
	Payload     json.RawMessage
	Priority    Priority
	MaxAttempts int
	State       State      // StateQueued, or StateScheduled for a future RunAt
	RunAt       *time.Time // nil means "run as soon as possible"
	// IdempotencyKey, if not empty, makes resubmitting the same request
	// return the original job instead of creating a new one.
	IdempotencyKey string
}
