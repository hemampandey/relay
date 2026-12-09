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
// It is a pure function (no database, no HTTP), so it is easy to unit-test.
func validateSubmit(req submitRequest) (job.NewJob, error) {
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
	// TODO(me): reject max_attempts outside the range 1..20 with the error
	// "max_attempts must be between 1 and 20". Then add two cases to the
	// table in submit_test.go: one with -1 and one with 21.
	// Hint: this is a single `if` with `||`, just like the RELAY_DATABASE_URL
	// check in internal/config/config.go.

	if req.RunAt != nil {
		return job.NewJob{}, errors.New("run_at is not supported yet")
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
