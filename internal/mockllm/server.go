// Package mockllm is a fake LLM HTTP server used for all testing, so tests
// never spend money or depend on a real provider.
//
// It can be told to misbehave on purpose: slow responses, server errors,
// rate limits (429) and requests that hang, each at a configurable rate.
// Phase 7 adds a log of every request ID received.
package mockllm

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net/http"
	"strconv"
	"sync"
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

// Config controls how the mock behaves. Rates are probabilities from 0 to 1;
// e.g. ErrorRate 0.05 means about 5% of requests get an HTTP 500.
type Config struct {
	Latency       time.Duration // average time per request
	LatencyJitter time.Duration // standard deviation around Latency
	TokensOut     int           // output tokens reported per response

	ErrorRate     float64       // chance of HTTP 500
	RateLimitRate float64       // chance of HTTP 429
	RetryAfter    time.Duration // Retry-After sent with each 429 (0 = header omitted)
	TimeoutRate   float64       // chance the request hangs until the client gives up

	// RequestsPerMinute, if above 0, makes the mock enforce a real rate
	// limit like a provider would: requests beyond it get a 429. This is
	// what Relay's adaptive limiter has to discover and adapt to.
	RequestsPerMinute float64
}

// maxHang bounds a simulated timeout, in case a client has no deadline.
const maxHang = 5 * time.Minute

// NewHandler returns the mock's HTTP handler.
func NewHandler(cfg Config) http.Handler {
	limiter := newBucket(cfg.RequestsPerMinute)

	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/complete", func(w http.ResponseWriter, r *http.Request) {
		var req Request
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "invalid JSON", http.StatusBadRequest)
			return
		}

		if !limiter.allow() {
			w.Header().Set("Retry-After", "1")
			http.Error(w, "rate limit exceeded", http.StatusTooManyRequests)
			return
		}

		// Pick this request's fate with one random roll, so the rates are
		// mutually exclusive: e.g. 5% errors + 2% 429s = 7% failures.
		roll := rand.Float64() //nolint:gosec // G404: simulated failures, not security
		switch {
		case roll < cfg.TimeoutRate:
			wait(r, maxHang) // hang; the client's own timeout fires first
			return
		case roll < cfg.TimeoutRate+cfg.RateLimitRate:
			if cfg.RetryAfter > 0 {
				w.Header().Set("Retry-After", strconv.Itoa(int(cfg.RetryAfter.Seconds())))
			}
			http.Error(w, "rate limited", http.StatusTooManyRequests)
			return
		case roll < cfg.TimeoutRate+cfg.RateLimitRate+cfg.ErrorRate:
			http.Error(w, "internal error", http.StatusInternalServerError)
			return
		}

		// Simulate a slow LLM, but stop early if the caller gives up.
		if !wait(r, latency(cfg)) {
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

// wait sleeps for d and returns true, or returns false early if the client
// disconnects. select waits on several channels and runs whichever is ready
// first: the timer firing, or the request's context being cancelled.
func wait(r *http.Request, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-r.Context().Done():
		return false
	}
}

// latency draws from a normal ("bell curve") distribution around
// cfg.Latency, so most requests take about the average and a few are much
// slower, like a real LLM. Negative draws are clamped to zero.
func latency(cfg Config) time.Duration {
	d := cfg.Latency + time.Duration(rand.NormFloat64()*float64(cfg.LatencyJitter)) //nolint:gosec // G404: simulated latency, not security
	return max(d, 0)
}

// estimateTokens uses the rough rule of thumb that one token is about four
// characters of English text, rounding up.
func estimateTokens(s string) int {
	return (len(s) + 3) / 4
}

// bucket is a simple in-memory token bucket holding one second's worth of
// requests. Unlike Relay's limiter it only has to work inside this one
// process, so a mutex is enough; no Redis needed.
type bucket struct {
	// mu guards the fields below. HTTP handlers run concurrently, one
	// goroutine per request, so without the lock two requests could read
	// and update `level` at the same time (a data race).
	mu    sync.Mutex
	rate  float64 // tokens per second; 0 = unlimited
	level float64
	last  time.Time
}

func newBucket(perMinute float64) *bucket {
	rate := perMinute / 60
	return &bucket{rate: rate, level: max(rate, 1), last: time.Now()}
}

func (b *bucket) allow() bool {
	if b.rate <= 0 {
		return true
	}
	b.mu.Lock()
	defer b.mu.Unlock() // unlock however we leave the function

	now := time.Now()
	b.level = min(max(b.rate, 1), b.level+now.Sub(b.last).Seconds()*b.rate)
	b.last = now
	if b.level < 1 {
		return false
	}
	b.level--
	return true
}
