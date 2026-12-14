package api

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/hemampandey/relay/internal/job"
)

const (
	defaultMaxAttempts = 5
	maxPromptChars     = 100_000
	maxRunAtAhead      = 30 * 24 * time.Hour // run_at may be at most 30 days away
)

// knownProviders lists the providers a job may name. Phase 4 adds "openai".
var knownProviders = map[string]bool{"mock": true}

// submitRequest is the JSON body of POST /v1/jobs. The `json:"..."` struct
// tags tell encoding/json which JSON key maps to which field.
type submitRequest struct {
	Type        string          `json:"type"`
	Provider    string          `json:"provider"`
	Payload     json.RawMessage `json:"payload"`
	Priority    string          `json:"priority"`
	MaxAttempts int             `json:"max_attempts"`
	RunAt       *time.Time      `json:"run_at"`
}

// validateSubmit checks a submit request and converts it into a job.NewJob.
// It is a pure function (no database, no HTTP, and the current time is
// passed in rather than read from the clock), so it is easy to unit-test.
func validateSubmit(req submitRequest, now time.Time) (job.NewJob, error) {
	if req.Type != job.TypeLLMCompletion {
		return job.NewJob{}, fmt.Errorf("type must be %q", job.TypeLLMCompletion)
	}
	if !knownProviders[req.Provider] {
		return job.NewJob{}, fmt.Errorf("unknown provider %q", req.Provider)
	}

	priority := job.Priority(req.Priority)
	switch priority {
	case "":
		priority = job.PriorityNormal
	case job.PriorityHigh, job.PriorityNormal:
	default:
		return job.NewJob{}, errors.New(`priority must be "high" or "normal"`)
	}

	maxAttempts := req.MaxAttempts
	if maxAttempts == 0 {
		maxAttempts = defaultMaxAttempts
	}
	// Reject, don't silently correct: a client asking for 50 attempts must
	// learn it won't get them, rather than quietly receiving 5.
	if maxAttempts < 1 || maxAttempts > 20 {
		return job.NewJob{}, errors.New("max_attempts must be between 1 and 20")
	}

	// A run_at in the future makes this a delayed job. One in the past (or
	// none) means "as soon as possible".
	state := job.StateQueued
	if req.RunAt != nil {
		if req.RunAt.After(now.Add(maxRunAtAhead)) {
			return job.NewJob{}, errors.New("run_at must be within 30 days")
		}
		if req.RunAt.After(now) {
			state = job.StateScheduled
		}
	}

	payload, err := validatePayload(req.Payload)
	if err != nil {
		return job.NewJob{}, err
	}

	return job.NewJob{
		Type:        req.Type,
		Provider:    req.Provider,
		Payload:     payload,
		Priority:    priority,
		MaxAttempts: maxAttempts,
		State:       state,
		RunAt:       req.RunAt,
	}, nil
}

// validatePayload checks an llm.completion payload and returns it
// re-encoded, so only known fields are ever stored.
func validatePayload(raw json.RawMessage) (json.RawMessage, error) {
	if len(raw) == 0 {
		return nil, errors.New("payload is required")
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()

	var p job.CompletionPayload
	if err := dec.Decode(&p); err != nil {
		return nil, fmt.Errorf("invalid payload: %w", err)
	}
	if p.Model == "" {
		return nil, errors.New("payload.model is required")
	}
	if p.Prompt == "" {
		return nil, errors.New("payload.prompt is required")
	}
	if len(p.Prompt) > maxPromptChars {
		return nil, fmt.Errorf("payload.prompt is longer than %d characters", maxPromptChars)
	}

	out, err := json.Marshal(p)
	if err != nil {
		return nil, fmt.Errorf("encode payload: %w", err)
	}
	return out, nil
}
