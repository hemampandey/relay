package provider

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/hemampandey/relay/internal/mockllm"
)

// Mock calls the mock LLM server (cmd/mockllm) over HTTP.
type Mock struct {
	baseURL string
	client  *http.Client
}

// NewMock returns a Mock provider that sends requests to baseURL,
// e.g. "http://mockllm:9000".
func NewMock(baseURL string, client *http.Client) *Mock {
	return &Mock{baseURL: baseURL, client: client}
}

// Name returns the provider name used in job submissions.
func (m *Mock) Name() string { return "mock" }

// Complete sends one completion request. The HTTP request is built with ctx,
// so if ctx is cancelled or times out, the call is aborted immediately.
func (m *Mock) Complete(ctx context.Context, req CompletionRequest) (CompletionResponse, error) {
	body, err := json.Marshal(mockllm.Request{
		RequestID: req.RequestID,
		Model:     req.Model,
		Prompt:    req.Prompt,
	})
	if err != nil {
		return CompletionResponse{}, fmt.Errorf("encode request: %w", err)
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, m.baseURL+"/v1/complete", bytes.NewReader(body))
	if err != nil {
		return CompletionResponse{}, fmt.Errorf("build request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")

	resp, err := m.client.Do(httpReq)
	if err != nil {
		return CompletionResponse{}, fmt.Errorf("call mock: %w", err)
	}
	// defer runs when the function returns, whichever return it is. Closing
	// the body returns the connection to the pool for reuse.
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		// Read at most 1 KiB of the error body; enough to log, not unbounded.
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return CompletionResponse{}, &StatusError{
			Provider:   m.Name(),
			StatusCode: resp.StatusCode,
			Body:       string(msg),
			RetryAfter: parseRetryAfter(resp.Header.Get("Retry-After")),
		}
	}

	var out mockllm.Response
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return CompletionResponse{}, fmt.Errorf("decode response: %w", err)
	}
	return CompletionResponse{Text: out.Text, TokensIn: out.TokensIn, TokensOut: out.TokensOut}, nil
}

// parseRetryAfter reads a Retry-After header given in whole seconds, e.g.
// "3". The header may also be an HTTP date; we don't use that form, so it
// (and anything unparsable) counts as "no hint" and returns 0.
func parseRetryAfter(v string) time.Duration {
	secs, err := strconv.Atoi(v)
	if err != nil || secs < 0 {
		return 0
	}
	return time.Duration(secs) * time.Second
}
