// Package mockllm is a fake LLM HTTP server used for all testing, so tests
// never spend money or depend on a real provider.
//
// It can be told to misbehave on purpose: slow responses, server errors,
// rate limits (429) and requests that hang, each at a configurable rate.
//
// It can also record every request it receives (request ID and outcome), so
// the chaos test can count how many times each job was actually executed.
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

	// RecordRequests keeps a log of every request, served at
	// GET /v1/requests. It grows without limit, so it is for tests only.
	RecordRequests bool
}

// Outcomes recorded in the request log.
const (
	OutcomeOK          = "ok"           // answered successfully: the work was done
	OutcomeError       = "error"        // answered with HTTP 500
	OutcomeRateLimited = "rate_limited" // answered with HTTP 429
	OutcomeTimeout     = "timeout"      // simulated hang
	// OutcomeClientGone: the caller disconnected (e.g. its worker was
	// killed) while the mock was "generating". A real provider would
	// usually still do, and bill, this work.
	OutcomeClientGone = "client_gone"
)

// Record is one entry in the request log.
type Record struct {
	RequestID string `json:"request_id"`
	Outcome   string `json:"outcome"`
}

// maxHang bounds a simulated timeout, in case a client has no deadline.
const maxHang = 5 * time.Minute

// NewHandler returns the mock's HTTP handler.
func NewHandler(cfg Config) http.Handler {
	limiter := newBucket(cfg.RequestsPerMinute)
	log := &requestLog{enabled: cfg.RecordRequests}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/complete", func(w http.ResponseWriter, r *http.Request) {
		var req Request
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "invalid JSON", http.StatusBadRequest)
			return
		}

		if !limiter.allow() {
			log.add(req.RequestID, OutcomeRateLimited)
			w.Header().Set("Retry-After", "1")
			http.Error(w, "rate limit exceeded", http.StatusTooManyRequests)
			return
		}

		// Pick this request's fate with one random roll, so the rates are
		// mutually exclusive: e.g. 5% errors + 2% 429s = 7% failures.
		roll := rand.Float64() //nolint:gosec // G404: simulated failures, not security
		switch {
		case roll < cfg.TimeoutRate:
			log.add(req.RequestID, OutcomeTimeout)
			wait(r, maxHang) // hang; the client's own timeout fires first
			return
		case roll < cfg.TimeoutRate+cfg.RateLimitRate:
			log.add(req.RequestID, OutcomeRateLimited)
			if cfg.RetryAfter > 0 {
				w.Header().Set("Retry-After", strconv.Itoa(int(cfg.RetryAfter.Seconds())))
			}
			http.Error(w, "rate limited", http.StatusTooManyRequests)
			return
		case roll < cfg.TimeoutRate+cfg.RateLimitRate+cfg.ErrorRate:
			log.add(req.RequestID, OutcomeError)
			http.Error(w, "internal error", http.StatusInternalServerError)
			return
		}

		// Simulate a slow LLM, but stop early if the caller gives up.
		if !wait(r, latency(cfg)) {
			log.add(req.RequestID, OutcomeClientGone)
			return
		}
		log.add(req.RequestID, OutcomeOK)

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
	// The request log as NDJSON: one JSON object per line, which can be
	// streamed and read line by line without loading it all at once.
	mux.HandleFunc("GET /v1/requests", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/x-ndjson")
		enc := json.NewEncoder(w) // Encode writes one value plus "\n"
		for _, rec := range log.snapshot() {
			if err := enc.Encode(rec); err != nil {
				return
			}
		}
	})
	return mux
}

// requestLog is an append-only, concurrency-safe list of Records.
type requestLog struct {
	enabled bool
	mu      sync.Mutex
	records []Record
}

func (l *requestLog) add(requestID, outcome string) {
	if !l.enabled {
		return
	}
	l.mu.Lock()
	l.records = append(l.records, Record{RequestID: requestID, Outcome: outcome})
	l.mu.Unlock()
}

// snapshot returns a copy, so it can be read without holding the lock while
// new requests keep appending.
func (l *requestLog) snapshot() []Record {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]Record(nil), l.records...)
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
