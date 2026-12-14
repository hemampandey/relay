// Package provider defines how workers talk to LLM providers.
package provider

import (
	"context"
	"fmt"
	"time"
)

// Provider is anything that can run a completion.
//
// This is a Go interface: a set of method signatures. Any type that has
// these methods satisfies the interface automatically. There is no
// "implements" keyword. The worker depends only on this interface, so it
// works the same with the mock, with OpenAI (Phase 4), or with a fake in a
// test.
type Provider interface {
	Name() string
	Complete(ctx context.Context, req CompletionRequest) (CompletionResponse, error)
}

// CompletionRequest is a provider-neutral completion request.
type CompletionRequest struct {
	// RequestID is unique per job attempt. The mock logs it so the chaos
	// test (Phase 7) can count jobs that were executed more than once.
	RequestID string
	Model     string
	Prompt    string
}

// CompletionResponse is a provider-neutral completion result.
type CompletionResponse struct {
	Text      string
	TokensIn  int
	TokensOut int
}

// StatusError is returned when a provider answers with a non-2xx HTTP status.
// Phase 2 inspects StatusCode to decide whether a failure is worth retrying.
type StatusError struct {
	Provider   string
	StatusCode int
	Body       string
	// RetryAfter is the provider's Retry-After header (usually sent with
	// 429), or 0 if absent.
	RetryAfter time.Duration
}

// Error makes StatusError satisfy Go's built-in error interface, which has
// exactly one method: Error() string.
func (e *StatusError) Error() string {
	return fmt.Sprintf("%s: HTTP %d: %s", e.Provider, e.StatusCode, e.Body)
}
