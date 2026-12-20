package provider

import (
	"net/http"
	"time"
)

// NewHTTPClient returns the HTTP client providers should use when up to
// `concurrency` calls run at once.
//
// Go's default transport keeps only 2 idle connections per host
// (http.DefaultMaxIdleConnsPerHost). With more calls than that in flight,
// every connection beyond the second is closed after its call, and the
// next call has to open a new one: a TCP handshake, plus a TLS handshake
// for HTTPS providers like OpenAI. Profiling showed a worker running 32
// calls at once spending about 46% of its CPU on dialing new connections.
// Keeping `concurrency` idle connections lets every call reuse one.
func NewHTTPClient(concurrency int) *http.Client {
	t := http.DefaultTransport.(*http.Transport).Clone() // keep Go's sensible defaults (proxy, HTTP/2, timeouts)
	t.MaxIdleConnsPerHost = concurrency
	t.MaxIdleConns = max(t.MaxIdleConns, 2*concurrency) // overall cap, across all hosts
	t.IdleConnTimeout = 90 * time.Second
	// No client-level Timeout: each call gets its own deadline from its
	// context (see worker.run), so a long LLM call isn't cut off here.
	return &http.Client{Transport: t}
}
