// Package mockllm is a fake LLM HTTP server used for all testing, so tests
// never spend money or depend on a real provider.
//
// Phase 1: fixed latency and token counts. Phase 2 adds configurable error,
// 429 and timeout rates; Phase 7 adds a log of every request ID received.
package mockllm

import (
	"encoding/json"
	"fmt"
	"net/http"
	"time"
)

// Request is the JSON body of POST /v1/complete.
type Request struct {
	RequestID string `json:"request_id"`
	Model     string `json:"model"`
	Prompt    string `json:"prompt"`
}

// Response is the JSON body the mock returns on success.
type Response struct {
	Text      string `json:"text"`
	TokensIn  int    `json:"tokens_in"`
	TokensOut int    `json:"tokens_out"`
}

// Config controls how the mock behaves.
type Config struct {
	Latency   time.Duration // how long each request takes
	TokensOut int           // output tokens reported per response
}

// NewHandler returns the mock's HTTP handler.
func NewHandler(cfg Config) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/complete", func(w http.ResponseWriter, r *http.Request) {
		var req Request
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "invalid JSON", http.StatusBadRequest)
			return
		}

		// Simulate a slow LLM, but stop early if the caller gives up.
		// select waits on several channels and runs whichever is ready first:
		// either the timer fires, or the request's context is cancelled.
		select {
		case <-time.After(cfg.Latency):
		case <-r.Context().Done():
			return
		}

		resp := Response{
			Text:      fmt.Sprintf("mock %s completion (%d chars of prompt)", req.Model, len(req.Prompt)),
			TokensIn:  estimateTokens(req.Prompt),
			TokensOut: cfg.TokensOut,
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(resp)
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok"))
	})
	return mux
}

// estimateTokens uses the rough rule of thumb that one token is about four
// characters of English text, rounding up.
func estimateTokens(s string) int {
	return (len(s) + 3) / 4
}
