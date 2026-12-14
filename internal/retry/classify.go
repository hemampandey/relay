package retry

import (
	"context"
	"errors"
	"net"
	"net/http"
	"time"

	"github.com/hemampandey/relay/internal/provider"
)

// Decision is the result of classifying an error.
type Decision struct {
	Retryable  bool
	Reason     string        // short label: "rate_limited", "timeout", ... (used for metrics in Phase 5)
	RetryAfter time.Duration // provider's hint, if any
}

// Classify decides whether an error is worth retrying.
//
//   - Retryable: timeouts, 5xx and 429. These are usually temporary, so
//     the same request may well succeed a little later.
//   - Not retryable: other 4xx and anything wrapped with Permanent. The
//     request itself is wrong, so sending it again can only fail again.
func Classify(err error) Decision {
	// errors.As walks the chain of wrapped errors (fmt.Errorf with %w) and,
	// if it finds one of the target's type, stores it in the target. That
	// is how we find a *StatusError even after other code has wrapped it.
	var perm *PermanentError
	if errors.As(err, &perm) {
		return Decision{Retryable: false, Reason: "permanent"}
	}

	var se *provider.StatusError
	if errors.As(err, &se) {
		switch {
		case se.StatusCode == http.StatusTooManyRequests:
			return Decision{Retryable: true, Reason: "rate_limited", RetryAfter: se.RetryAfter}
		case se.StatusCode >= 500:
			return Decision{Retryable: true, Reason: "server_error"}
		// TODO(me): HTTP 408 (Request Timeout) is a 4xx code, but it means
		// "the server gave up waiting", which is temporary. Add a case that
		// makes it retryable with Reason "timeout", then add a test case for
		// it in classify_test.go. Hint: http.StatusRequestTimeout.
		default:
			return Decision{Retryable: false, Reason: "client_error"}
		}
	}

	// Our own per-call deadline (context.WithTimeout in the worker) expired.
	if errors.Is(err, context.DeadlineExceeded) {
		return Decision{Retryable: true, Reason: "timeout"}
	}
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		return Decision{Retryable: true, Reason: "timeout"}
	}

	// Anything else (e.g. "connection refused" while the provider restarts)
	// is assumed temporary. That is safe because attempts are capped.
	return Decision{Retryable: true, Reason: "network"}
}

// PermanentError marks an error that must never be retried, such as a
// payload that cannot be decoded.
type PermanentError struct {
	Err error
}

// Permanent wraps err so that Classify treats it as non-retryable.
func Permanent(err error) error {
	return &PermanentError{Err: err}
}

func (e *PermanentError) Error() string { return e.Err.Error() }

// Unwrap exposes the wrapped error, so errors.Is/As can see through
// PermanentError to whatever is inside it.
func (e *PermanentError) Unwrap() error { return e.Err }
