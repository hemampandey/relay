package api

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/hemampandey/relay/internal/config"
	"github.com/hemampandey/relay/internal/metrics"
)

// newTestServer builds a Server with no database or Redis. That is enough
// for every route that fails before touching them (health, auth, bad JSON).
// Routes that need real storage are covered by the integration test.
func newTestServer() http.Handler {
	return New(Deps{
		Keys:    []config.APIKey{{ID: "tester", Secret: "secret-key"}},
		Metrics: metrics.New(),
		Logger:  slog.New(slog.NewTextHandler(io.Discard, nil)),
	}).Routes()
}

func TestMetricsEndpoint(t *testing.T) {
	t.Parallel()
	h := newTestServer()

	// Make one request first, so the HTTP latency histogram has a sample.
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/healthz", nil))

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))

	require.Equal(t, http.StatusOK, rec.Code)
	body := rec.Body.String()
	// Labelled by route pattern, and no API key needed to scrape.
	require.Contains(t, body, `relay_http_request_duration_seconds_count{code="200",method="GET",route="/healthz"} 1`)
	require.Contains(t, body, "go_goroutines") // standard runtime metrics
}

func TestHealthz(t *testing.T) {
	t.Parallel()

	rec := httptest.NewRecorder()
	newTestServer().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))

	require.Equal(t, http.StatusOK, rec.Code)
	require.JSONEq(t, `{"status":"ok"}`, rec.Body.String())
}

func TestAPIKeyRequired(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		key      string
		wantCode int
	}{
		{name: "no key", key: "", wantCode: http.StatusUnauthorized},
		{name: "wrong key", key: "nope", wantCode: http.StatusUnauthorized},
		// A valid key gets past auth and fails later on the empty body,
		// which proves the middleware let it through.
		{name: "valid key", key: "secret-key", wantCode: http.StatusBadRequest},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			req := httptest.NewRequest(http.MethodPost, "/v1/jobs", strings.NewReader(""))
			if tc.key != "" {
				req.Header.Set("X-API-Key", tc.key)
			}
			rec := httptest.NewRecorder()
			newTestServer().ServeHTTP(rec, req)

			require.Equal(t, tc.wantCode, rec.Code)
		})
	}
}

func TestSubmitRejectsLongIdempotencyKey(t *testing.T) {
	t.Parallel()

	body := `{"type":"llm.completion","provider":"mock","payload":{"model":"small","prompt":"hi"}}`
	req := httptest.NewRequest(http.MethodPost, "/v1/jobs", strings.NewReader(body))
	req.Header.Set("X-API-Key", "secret-key")
	// One character over the limit. The request is otherwise valid, so the
	// 400 can only come from the key-length check. The test server has no
	// database, so a key that passed the check would crash with a 500.
	req.Header.Set("Idempotency-Key", strings.Repeat("k", maxIdempotencyKeyLen+1))
	rec := httptest.NewRecorder()
	newTestServer().ServeHTTP(rec, req)

	require.Equal(t, http.StatusBadRequest, rec.Code)
	require.Contains(t, rec.Body.String(), "Idempotency-Key must be at most 255 characters")
}

func TestSubmitRejectsBadJSON(t *testing.T) {
	t.Parallel()

	req := httptest.NewRequest(http.MethodPost, "/v1/jobs", strings.NewReader(`{"type": "llm.completion", "promt": "typo"}`))
	req.Header.Set("X-API-Key", "secret-key")
	rec := httptest.NewRecorder()
	newTestServer().ServeHTTP(rec, req)

	require.Equal(t, http.StatusBadRequest, rec.Code)
	require.Contains(t, rec.Body.String(), "unknown field")
}

func TestListRejectsBadFilters(t *testing.T) {
	t.Parallel()
	for _, q := range []string{"?state=lost", "?limit=0", "?limit=101", "?limit=ten"} {
		req := httptest.NewRequest(http.MethodGet, "/v1/jobs"+q, nil)
		req.Header.Set("X-API-Key", "secret-key")
		rec := httptest.NewRecorder()
		newTestServer().ServeHTTP(rec, req)
		require.Equal(t, http.StatusBadRequest, rec.Code, q)
	}
}

func TestDashboardIsServedAtRoot(t *testing.T) {
	t.Parallel()
	rec := httptest.NewRecorder()
	newTestServer().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	require.Equal(t, http.StatusOK, rec.Code)
	require.Contains(t, rec.Header().Get("Content-Type"), "text/html")
}
