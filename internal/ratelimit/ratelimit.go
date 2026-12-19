// Package ratelimit keeps all workers, together, under each provider's
// rate limits, and slows down automatically when a provider says "too many
// requests" (HTTP 429).
//
// Each provider has two token buckets in Redis: one for requests per minute
// and one for (LLM) tokens per minute. A bucket refills continuously at the
// limit's rate and holds at most a few seconds' worth (the burst window).
// A call may proceed only when both buckets can pay for it.
package ratelimit

import (
	"context"
	_ "embed" // the blank import enables the //go:embed directives below
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// The embed directives below copy each file's contents into a variable at
// compile time, so the Lua scripts live in readable .lua files but ship
// inside the binary.
var (
	//go:embed take.lua
	takeLua string
	//go:embed feedback.lua
	feedbackLua string
)

// redis.NewScript sends the script by its SHA1 hash (EVALSHA) and only
// uploads the full text if Redis hasn't seen it yet, saving bandwidth.
var (
	takeScript     = redis.NewScript(takeLua)
	feedbackScript = redis.NewScript(feedbackLua)
)

// Limit is one provider's configured rate limit. Zero means "no limit" for
// that dimension.
type Limit struct {
	RequestsPerMinute float64
	TokensPerMinute   float64
}

// Config tunes the limiter. The zero value of each field gets a default.
type Config struct {
	// Burst is how much rate each bucket can save up: 10s means up to 10
	// seconds' worth of requests may be sent at once after an idle period.
	Burst time.Duration
	// IncreaseStep is added to the adaptive factor after each success.
	IncreaseStep float64
	// MinFactor is the lowest the adaptive factor can fall.
	MinFactor float64
	// DecreaseCooldown is the minimum time between two halvings.
	DecreaseCooldown time.Duration
}

// Limiter enforces per-provider limits shared by every worker.
type Limiter struct {
	rdb    *redis.Client
	limits map[string]Limit
	cfg    Config
}

// New returns a Limiter. Providers missing from limits are not limited.
func New(rdb *redis.Client, limits map[string]Limit, cfg Config) *Limiter {
	if cfg.Burst == 0 {
		cfg.Burst = 10 * time.Second
	}
	if cfg.IncreaseStep == 0 {
		cfg.IncreaseStep = 0.01 // 50 successes to climb from 0.5 back to 1
	}
	if cfg.MinFactor == 0 {
		cfg.MinFactor = 0.05
	}
	if cfg.DecreaseCooldown == 0 {
		cfg.DecreaseCooldown = 2 * time.Second
	}
	return &Limiter{rdb: rdb, limits: limits, cfg: cfg}
}

func keys(provider string) []string {
	p := "relay:ratelimit:" + provider
	return []string{p + ":requests", p + ":tokens", p + ":adaptive"}
}

// Wait blocks until the provider's buckets allow one request using `tokens`
// tokens, then takes them. It returns how long it waited. It never gives
// up on its own: a job that can't get a token waits rather than calling the
// provider anyway, and is never dropped. Only ctx cancellation stops it.
func (l *Limiter) Wait(ctx context.Context, provider string, tokens int) (time.Duration, error) {
	start := time.Now()
	for {
		allowed, retryIn, err := l.take(ctx, provider, tokens)
		if err != nil {
			return time.Since(start), err
		}
		if allowed {
			return time.Since(start), nil
		}
		// Sleep for the time the script computed, but wake up at least
		// once a second: another worker may get there first, or the
		// adaptive factor may change, so the answer can go stale.
		t := time.NewTimer(min(retryIn, time.Second))
		select {
		case <-t.C:
		case <-ctx.Done():
			t.Stop()
			return time.Since(start), ctx.Err()
		}
	}
}

// take makes one attempt to take from the buckets.
func (l *Limiter) take(ctx context.Context, provider string, tokens int) (bool, time.Duration, error) {
	lim, ok := l.limits[provider]
	if !ok || (lim.RequestsPerMinute <= 0 && lim.TokensPerMinute <= 0) {
		return true, 0, nil // not limited
	}
	res, err := takeScript.Run(ctx, l.rdb, keys(provider),
		lim.RequestsPerMinute, lim.TokensPerMinute, tokens, l.cfg.Burst.Milliseconds(),
	).Int64Slice()
	if err != nil {
		return false, 0, fmt.Errorf("rate limit %s: %w", provider, err)
	}
	return res[0] == 1, time.Duration(res[1]) * time.Millisecond, nil
}

// OnRateLimited records a 429 from the provider: halve its rate (at most
// once per DecreaseCooldown). It returns the new factor.
func (l *Limiter) OnRateLimited(ctx context.Context, provider string) (float64, error) {
	return l.feedback(ctx, provider, "decrease")
}

// OnSuccess records a successful call: nudge the rate back up a little.
func (l *Limiter) OnSuccess(ctx context.Context, provider string) (float64, error) {
	return l.feedback(ctx, provider, "increase")
}

// Factor returns the provider's current adaptive factor (1 = full limit).
func (l *Limiter) Factor(ctx context.Context, provider string) (float64, error) {
	v, err := l.rdb.HGet(ctx, keys(provider)[2], "factor").Result()
	if errors.Is(err, redis.Nil) {
		return 1, nil
	}
	if err != nil {
		return 0, err
	}
	return strconv.ParseFloat(v, 64)
}

func (l *Limiter) feedback(ctx context.Context, provider, mode string) (float64, error) {
	if _, ok := l.limits[provider]; !ok {
		return 1, nil // unlimited providers have nothing to adapt
	}
	v, err := feedbackScript.Run(ctx, l.rdb, keys(provider)[2:],
		mode, l.cfg.IncreaseStep, l.cfg.MinFactor, l.cfg.DecreaseCooldown.Milliseconds(),
	).Text()
	if err != nil {
		return 0, fmt.Errorf("rate limit feedback %s: %w", provider, err)
	}
	return strconv.ParseFloat(v, 64)
}
