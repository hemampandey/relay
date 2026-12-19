package provider

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// These tests point the adapter at a fake server that imitates OpenAI's
// API. They check what we send and how we read the answer, with no network
// access, no API key and no cost.

func TestOpenAISendsChatCompletionRequest(t *testing.T) {
	t.Parallel()

	// The handler runs on the server's goroutine, not the test's. require
	// (which calls t.FailNow) must only be used on the test goroutine, so
	// the handler uses assert, which records a failure and carries on.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/chat/completions", r.URL.Path)
		assert.Equal(t, "Bearer test-key", r.Header.Get("Authorization"))

		var body openAIRequest
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		assert.Equal(t, "gpt-test", body.Model)
		assert.Equal(t, []openAIMessage{{Role: "user", Content: "hello"}}, body.Messages)

		_, _ = w.Write([]byte(`{
			"choices": [{"message": {"role": "assistant", "content": "hi there"}}],
			"usage": {"prompt_tokens": 9, "completion_tokens": 3, "total_tokens": 12}
		}`))
	}))
	t.Cleanup(srv.Close)

	o := NewOpenAI("test-key", srv.URL, srv.Client())
	resp, err := o.Complete(t.Context(), CompletionRequest{Model: "gpt-test", Prompt: "hello"})

	require.NoError(t, err)
	require.Equal(t, CompletionResponse{Text: "hi there", TokensIn: 9, TokensOut: 3}, resp)
}

func TestOpenAIRateLimitBecomesStatusError(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Retry-After", "7")
		http.Error(w, `{"error":{"message":"rate limited"}}`, http.StatusTooManyRequests)
	}))
	t.Cleanup(srv.Close)

	_, err := NewOpenAI("k", srv.URL, srv.Client()).Complete(t.Context(), CompletionRequest{Model: "m", Prompt: "p"})

	var se *StatusError
	require.True(t, errors.As(err, &se))
	require.Equal(t, http.StatusTooManyRequests, se.StatusCode)
	require.Equal(t, 7*time.Second, se.RetryAfter)
	require.Equal(t, "openai", se.Provider)
}
